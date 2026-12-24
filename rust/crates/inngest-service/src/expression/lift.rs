//! Go `github.com/inngest/expr` `liftLiterals` (lift.go), which every Go
//! evaluation goes through (`expressions.NewExpressionEvaluator`): quoted and
//! numeric literals become `vars.a` ... `vars.z` before the expression is
//! parsed. It is observable: string escapes are not processed, and prefixed
//! literals (`r'..'`, `b'..'`) turn into unknown identifiers.

use cel::Value;
use std::collections::HashMap;
use std::sync::Arc;

const NAMES: &[u8] = b"abcdefghijklmnopqrstuvwxyz";

/// The rewritten expression and the values of the lifted `vars`.
pub(super) fn lift(expression: &str) -> (String, HashMap<String, Value>) {
    // Go never lifts an expression twice.
    if expression.contains("vars.") {
        return (expression.to_owned(), HashMap::new());
    }
    let mut lifter = Lifter {
        source: expression.as_bytes(),
        index: 0,
        out: Vec::with_capacity(expression.len()),
        vars: HashMap::new(),
        previous: 0,
        brackets: 0,
    };
    lifter.run();
    // Only ASCII is inserted or removed, and cuts fall on ASCII delimiters.
    let out = String::from_utf8_lossy(&lifter.out).trim().to_owned();
    (out, lifter.vars)
}

struct Lifter<'a> {
    source: &'a [u8],
    index: usize,
    out: Vec<u8>,
    vars: HashMap<String, Value>,
    previous: u8,
    brackets: i32,
}

fn is_identifier(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

impl Lifter<'_> {
    fn peek(&self, offset: usize) -> u8 {
        self.source.get(self.index + offset).copied().unwrap_or(0)
    }

    fn digits(&mut self) {
        while self.peek(0).is_ascii_digit() {
            self.index += 1;
        }
    }

    fn exponent(&mut self) -> bool {
        if !matches!(self.peek(0), b'e' | b'E') {
            return false;
        }
        self.index += 1;
        if matches!(self.peek(0), b'+' | b'-') {
            self.index += 1;
        }
        self.digits();
        true
    }

    fn push(&mut self, byte: u8) {
        self.out.push(byte);
        self.previous = byte;
    }

    fn text(&self, start: usize) -> String {
        String::from_utf8_lossy(&self.source[start..self.index]).into_owned()
    }

    fn keep(&mut self, text: &str) {
        self.out.extend_from_slice(text.as_bytes());
        if let Some(last) = text.bytes().last() {
            self.previous = last;
        }
    }

    fn lift(&mut self, value: Value) {
        let Some(&letter) = NAMES.get(self.vars.len()) else {
            // Out of names: the literal stays where it was.
            let text = match &value {
                Value::String(text) => format!("{:?}", text.as_str()),
                Value::Int(number) => number.to_string(),
                Value::Float(number) => number.to_string(),
                other => format!("{other:?}"),
            };
            self.keep(&text);
            return;
        };
        self.vars.insert(char::from(letter).to_string(), value);
        self.out.extend_from_slice(b"vars.");
        self.push(letter);
    }

    fn run(&mut self) {
        let mut comment = false;
        while self.index < self.source.len() {
            let byte = self.source[self.index];
            self.index += 1;
            if comment {
                if byte != b'\n' {
                    continue;
                }
                comment = false;
            }
            match byte {
                b'/' if self.peek(0) == b'/' => comment = true,
                b'"' | b'\'' => {
                    let value = self.string(byte);
                    self.lift(Value::String(Arc::new(value)));
                }
                b'.' if !is_identifier(self.previous) && self.peek(0).is_ascii_digit() => {
                    let start = self.index - 1;
                    self.digits();
                    self.exponent();
                    self.float(start);
                }
                b'[' => {
                    self.brackets += 1;
                    self.push(byte);
                }
                b']' => {
                    self.brackets -= 1;
                    self.push(byte);
                }
                b'0'..=b'9' if !is_identifier(self.previous) => self.number(byte),
                _ => self.push(byte),
            }
        }
    }

    fn float(&mut self, start: usize) {
        let text = self.text(start);
        match text.parse::<f64>() {
            Ok(number) if number.is_finite() => self.lift(Value::Float(number)),
            _ => self.keep(&text),
        }
    }

    fn number(&mut self, first: u8) {
        // Array indices and 0x/0b/0o literals are left alone.
        if self.brackets > 0 || (first == b'0' && self.peek(0).is_ascii_alphabetic()) {
            self.push(first);
            return;
        }
        let start = self.index - 1;
        self.digits();
        if matches!(self.peek(0), b'u' | b'U') {
            self.index += 1;
            let text = self.text(start);
            self.keep(&text);
            return;
        }
        let mut float = false;
        if self.peek(0) == b'.' && self.peek(1).is_ascii_digit() {
            float = true;
            self.index += 1;
            self.digits();
        }
        if self.exponent() || float {
            self.float(start);
            return;
        }
        let text = self.text(start);
        match text.parse::<i64>() {
            Ok(number) => self.lift(Value::Int(number)),
            Err(_) => self.keep(&text),
        }
    }

    /// The raw text between the quotes: escapes are skipped over, not decoded.
    fn string(&mut self, quote: u8) -> String {
        let start = self.index;
        while self.index < self.source.len() {
            let byte = self.source[self.index];
            if byte == b'\\' && self.index + 1 < self.source.len() {
                self.index += 2;
                continue;
            }
            if byte == quote {
                let value = self.text(start);
                self.index += 1;
                return value;
            }
            self.index += 1;
        }
        // Unterminated: Go drops a trailing quote left by a final `\"`.
        let mut value = self.text(start);
        if value.as_bytes().last() == Some(&quote) {
            value.pop();
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_become_vars() {
        let (text, vars) = lift("a.b == 'x\\n' && c[0] > 1.5 // note");
        assert_eq!(text, "a.b == vars.a && c[0] > vars.b");
        assert_eq!(vars["a"], Value::String(Arc::new("x\\n".to_owned())));
        assert_eq!(vars["b"], Value::Float(1.5));
        assert_eq!(lift("vars.a == 'x'").0, "vars.a == 'x'");
    }
}
