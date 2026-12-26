//! Bounded exported-method/selected-value DATA only. No executor policy or authority.
use super::{MAX_EVENT_BYTES, MAX_FINISH_BYTES, TerminalError, TerminalOutputV1};
use crate::{go_json::go_json, json};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

// Go accepts a full 4 MiB step result. Leave room for the error fields and
// wrapper metadata that accompany that result in the terminal projection.
const INPUT: usize = crate::MAX_STEP_OUTPUT + 1024 * 1024;
const STRING: usize = 65536;
const NODES: usize = 32768;
const DEFAULT: &str = "Function execution error";
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorDataError {
    InputOversize,
    ErrorWireOversize,
    InvalidErrorRaw,
    InvalidResultRaw,
    DuplicateKey,
    DepthLimit,
    NodeLimit,
    StringLimit,
    UnsupportedGoValue,
    UnsupportedUnicode,
    UnsupportedInnerQuote,
    PartialGoDecodeUnsupported,
}
impl std::fmt::Display for ErrorDataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "terminal error data: {self:?}")
    }
}
impl std::error::Error for ErrorDataError {}
#[derive(Clone, Debug)]
pub struct StandardErrorFieldsV1 {
    pub error: String,
    pub name: String,
    pub message: String,
    pub stack: String,
    pub cause_raw: Option<String>,
}
#[derive(Clone, Debug)]
pub struct UserErrorFieldsV1 {
    pub name: String,
    pub message: String,
    pub stack: String,
    pub data_raw: Option<String>,
    pub no_retry: bool,
    pub cause_raw: Option<String>,
}
#[derive(Debug)]
pub enum GoErrorFieldDataV1 {
    Json(Value),
    Bytes(Vec<u8>),
    RawJson(String),
}
#[derive(Debug)]
pub enum GoDriverOutputDataV1 {
    Nil,
    Text(String),
    Bytes(Vec<u8>),
    RawJson(String),
    Map(BTreeMap<String, GoErrorFieldDataV1>),
    OtherJson(Value),
    TypedStandard(StandardErrorFieldsV1),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalErrorEncodingV1 {
    GoStandardError,
    GoUserError,
}
#[derive(Debug)]
pub struct TerminalErrorDataV1 {
    encoding: TerminalErrorEncodingV1,
    wire: String,
}

#[derive(Default)]
struct Budget {
    bytes: usize,
    nodes: usize,
}
impl Budget {
    fn bytes(&mut self, n: usize) -> Result<(), ErrorDataError> {
        self.bytes = self
            .bytes
            .checked_add(n)
            .ok_or(ErrorDataError::InputOversize)?;
        if self.bytes > INPUT {
            return Err(ErrorDataError::InputOversize);
        }
        Ok(())
    }
    // Byte admission reads only borrowed facts. Materialized trees already belong
    // to the caller: keep one iterator per nesting level, never queue children.
    // This O(existing nesting) metadata does not enforce the later depth profile.
    fn value_bytes(&mut self, root: &Value) -> Result<(), ErrorDataError> {
        enum Children<'a> {
            Array(std::slice::Iter<'a, Value>),
            Object(serde_json::map::Iter<'a>),
        }
        let mut parents = Vec::new();
        let mut next = Some(root);
        loop {
            if let Some(value) = next.take() {
                match value {
                    Value::String(s) => self.bytes(s.len())?,
                    Value::Array(a) => parents.push(Children::Array(a.iter())),
                    Value::Object(o) => parents.push(Children::Object(o.iter())),
                    _ => {}
                }
            }
            let child = match parents.last_mut() {
                None => return Ok(()),
                Some(Children::Array(a)) => a.next().map(|v| (None, v)),
                Some(Children::Object(o)) => o.next().map(|(k, v)| (Some(k), v)),
            };
            if let Some((key, value)) = child {
                if let Some(key) = key {
                    self.bytes(key.len())?;
                }
                next = Some(value);
            } else {
                parents.pop();
            }
        }
    }
    fn fields_bytes<'a>(
        &mut self,
        strings: impl IntoIterator<Item = &'a str>,
        raw: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), ErrorDataError> {
        for s in strings.into_iter().chain(raw) {
            self.bytes(s.len())?;
        }
        Ok(())
    }
    fn standard_bytes(&mut self, s: &StandardErrorFieldsV1) -> Result<(), ErrorDataError> {
        self.fields_bytes(
            [
                s.error.as_str(),
                s.name.as_str(),
                s.message.as_str(),
                s.stack.as_str(),
            ],
            s.cause_raw.as_deref(),
        )
    }
    fn string(&mut self, s: &str) -> Result<(), ErrorDataError> {
        self.string_with_limit(s, STRING)
    }
    fn string_with_limit(&mut self, s: &str, max_string: usize) -> Result<(), ErrorDataError> {
        self.bytes(s.len())?;
        if s.len() > max_string {
            return Err(ErrorDataError::StringLimit);
        }
        Ok(())
    }
    fn nodes(&mut self, n: usize) -> Result<(), ErrorDataError> {
        self.nodes = self.nodes.checked_add(n).ok_or(ErrorDataError::NodeLimit)?;
        if self.nodes > NODES {
            return Err(ErrorDataError::NodeLimit);
        }
        Ok(())
    }
    fn value(&mut self, v: &Value, depth: usize) -> Result<(), ErrorDataError> {
        self.value_with_string_limit(v, depth, STRING)
    }
    fn value_with_string_limit(
        &mut self,
        v: &Value,
        depth: usize,
        max_string: usize,
    ) -> Result<(), ErrorDataError> {
        let mut pending = vec![(v, depth)];
        while let Some((v, d)) = pending.pop() {
            if d > 64 {
                return Err(ErrorDataError::DepthLimit);
            }
            self.nodes(1)?;
            match v {
                Value::String(s) => self.string_with_limit(s, max_string)?,
                Value::Number(n) if !n.as_f64().is_some_and(f64::is_finite) => {
                    return Err(ErrorDataError::UnsupportedGoValue);
                }
                Value::Array(a) => {
                    if a.len() > NODES - self.nodes || pending.len() > NODES - self.nodes - a.len()
                    {
                        return Err(ErrorDataError::NodeLimit);
                    }
                    pending.extend(a.iter().map(|v| (v, d + 1)));
                }
                Value::Object(o) => {
                    if o.len() > NODES - self.nodes || pending.len() > NODES - self.nodes - o.len()
                    {
                        return Err(ErrorDataError::NodeLimit);
                    }
                    for (k, v) in o {
                        self.string_with_limit(k, max_string)?;
                        pending.push((v, d + 1));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
    fn raw(
        &mut self,
        raw: &str,
        depth: usize,
        tolerate_syntax: bool,
    ) -> Result<(), ErrorDataError> {
        self.raw_with_string_limit(raw, depth, tolerate_syntax, STRING)
    }
    fn raw_with_string_limit(
        &mut self,
        raw: &str,
        depth: usize,
        tolerate_syntax: bool,
        max_string: usize,
    ) -> Result<(), ErrorDataError> {
        self.bytes(raw.len())?;
        match raw_profile_with_string_limit(raw, depth, max_string) {
            Ok(n) => self.nodes(n),
            Err(ErrorDataError::InvalidErrorRaw) if tolerate_syntax => Ok(()),
            Err(e) => Err(e),
        }
    }
}
fn hex4(b: &[u8]) -> Option<u16> {
    if b.len() != 4 {
        return None;
    }
    b.iter().try_fold(0_u16, |n, c| {
        Some(n * 16 + (*c as char).to_digit(16)? as u16)
    })
}
// Measure decoded JSON strings BEFORE allocating them; this is not a formatter.
fn string_len(raw: &str) -> Result<usize, ErrorDataError> {
    string_len_with_limit(raw, STRING)
}
fn string_len_with_limit(raw: &str, max_string: usize) -> Result<usize, ErrorDataError> {
    let b = raw.as_bytes();
    let mut i = 1;
    let mut n = 0_usize;
    while i + 1 < b.len() {
        let width = if b[i] != b'\\' {
            let c = raw[i..]
                .chars()
                .next()
                .ok_or(ErrorDataError::UnsupportedUnicode)?;
            i += c.len_utf8();
            c.len_utf8()
        } else {
            i += 1;
            if b[i] != b'u' {
                i += 1;
                1
            } else {
                let u = hex4(&b[i + 1..i + 5]).ok_or(ErrorDataError::InvalidErrorRaw)?;
                i += 5;
                if (0xd800..=0xdbff).contains(&u) {
                    if b.get(i..i + 2) != Some(b"\\u") {
                        return Err(ErrorDataError::UnsupportedUnicode);
                    }
                    let low = b
                        .get(i + 2..i + 6)
                        .and_then(hex4)
                        .ok_or(ErrorDataError::UnsupportedUnicode)?;
                    if !(0xdc00..=0xdfff).contains(&low) {
                        return Err(ErrorDataError::UnsupportedUnicode);
                    }
                    i += 6;
                    4
                } else if (0xdc00..=0xdfff).contains(&u) {
                    return Err(ErrorDataError::UnsupportedUnicode);
                } else {
                    char::from_u32(u as u32)
                        .ok_or(ErrorDataError::UnsupportedUnicode)?
                        .len_utf8()
                }
            }
        };
        n = n.checked_add(width).ok_or(ErrorDataError::StringLimit)?;
        if n > max_string {
            return Err(ErrorDataError::StringLimit);
        }
    }
    Ok(n)
}
fn end(b: &[u8], i: usize) -> Result<usize, ErrorDataError> {
    json::end(b, i).map_err(|_| ErrorDataError::InvalidErrorRaw)
}
fn decoded_string(raw: &str) -> Result<String, ErrorDataError> {
    if !raw.starts_with('"') {
        return Err(ErrorDataError::UnsupportedGoValue);
    }
    string_len(raw)?;
    serde_json::from_str(raw).map_err(|_| ErrorDataError::UnsupportedUnicode)
}
fn fields(raw: &str) -> Result<BTreeMap<String, &str>, ErrorDataError> {
    let b = raw.as_bytes();
    let mut i = json::skip(b, 0);
    if b.get(i) != Some(&b'{') {
        return Err(ErrorDataError::UnsupportedGoValue);
    }
    i = json::skip(b, i + 1);
    let mut out = BTreeMap::new();
    while b.get(i) != Some(&b'}') {
        let k = end(b, i)?;
        let key = decoded_string(&raw[i..k])?;
        i = json::skip(b, json::skip(b, k) + 1);
        let j = end(b, i)?;
        if out.insert(key, &raw[i..j]).is_some() {
            return Err(ErrorDataError::DuplicateKey);
        }
        i = json::skip(b, j);
        if b.get(i) == Some(&b',') {
            i = json::skip(b, i + 1);
        } else {
            break;
        }
    }
    Ok(out)
}
// Iterative structural/profile pass before serde Value allocation. Raw numbers stay tokens.
fn raw_profile(raw: &str, base: usize) -> Result<usize, ErrorDataError> {
    raw_profile_with_string_limit(raw, base, STRING)
}
fn raw_profile_with_string_limit(
    raw: &str,
    base: usize,
    max_string: usize,
) -> Result<usize, ErrorDataError> {
    if raw.len() > INPUT {
        return Err(ErrorDataError::InputOversize);
    }
    let b = raw.as_bytes();
    let start = json::skip(b, 0);
    let finish = end(b, start)?;
    if json::skip(b, finish) != b.len() {
        return Err(ErrorDataError::InvalidErrorRaw);
    }
    let mut pending = vec![(start, finish, base)];
    let mut nodes = 0;
    while let Some((a, z, d)) = pending.pop() {
        if d > 64 {
            return Err(ErrorDataError::DepthLimit);
        }
        nodes += 1;
        if nodes > NODES {
            return Err(ErrorDataError::NodeLimit);
        }
        match b[a] {
            b'"' => {
                string_len_with_limit(&raw[a..z], max_string)?;
            }
            b'{' | b'[' => {
                let object = b[a] == b'{';
                let mut seen = BTreeSet::new();
                let mut i = json::skip(b, a + 1);
                while i < z - 1 {
                    if object {
                        let k = end(b, i)?;
                        let key = decoded_string(&raw[i..k])?;
                        if !seen.insert(key) {
                            return Err(ErrorDataError::DuplicateKey);
                        }
                        i = json::skip(b, json::skip(b, k) + 1);
                    }
                    let j = end(b, i)?;
                    if pending.len() >= NODES - nodes {
                        return Err(ErrorDataError::NodeLimit);
                    }
                    pending.push((i, j, d + 1));
                    i = json::skip(b, j);
                    if b.get(i) == Some(&b',') {
                        i = json::skip(b, i + 1);
                    } else {
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(nodes)
}
// Complete checked byte admission precedes any intrinsic profile inspection.
// Raw/byte lengths need no parsing, UTF-8, key decoding, cloning or encoding.
fn bytes_preflight(output: &GoDriverOutputDataV1, err: Option<&str>) -> Result<(), ErrorDataError> {
    let mut b = Budget::default();
    if let Some(s) = err {
        b.bytes(s.len())?;
    }
    match output {
        GoDriverOutputDataV1::Nil => {}
        GoDriverOutputDataV1::Text(s) | GoDriverOutputDataV1::RawJson(s) => b.bytes(s.len())?,
        GoDriverOutputDataV1::Bytes(v) => b.bytes(v.len())?,
        GoDriverOutputDataV1::OtherJson(v) => b.value_bytes(v)?,
        GoDriverOutputDataV1::TypedStandard(s) => b.standard_bytes(s)?,
        GoDriverOutputDataV1::Map(m) => {
            for (k, v) in m {
                b.bytes(k.len())?;
                match v {
                    GoErrorFieldDataV1::Json(v) => b.value_bytes(v)?,
                    GoErrorFieldDataV1::Bytes(v) => b.bytes(v.len())?,
                    GoErrorFieldDataV1::RawJson(s) => b.bytes(s.len())?,
                }
            }
        }
    }
    Ok(())
}
fn preflight(output: &GoDriverOutputDataV1, err: Option<&str>) -> Result<(), ErrorDataError> {
    bytes_preflight(output, err)?;
    let mut b = Budget::default();
    if let Some(s) = err {
        b.string_with_limit(s, MAX_FINISH_BYTES)?;
    }
    match output {
        GoDriverOutputDataV1::Nil => b.nodes(1)?,
        GoDriverOutputDataV1::Text(s) => {
            b.nodes(1)?;
            b.string_with_limit(s, MAX_FINISH_BYTES)?;
        }
        GoDriverOutputDataV1::Bytes(s) => {
            b.nodes(1)?;
            b.bytes(s.len())?;
        }
        GoDriverOutputDataV1::RawJson(s) => {
            b.raw_with_string_limit(s, 0, true, MAX_FINISH_BYTES)?
        }
        GoDriverOutputDataV1::OtherJson(v) => {
            if v.is_null() || v.is_string() || v.is_object() {
                return Err(ErrorDataError::UnsupportedGoValue);
            }
            b.value_with_string_limit(v, 0, MAX_FINISH_BYTES)?;
        }
        GoDriverOutputDataV1::TypedStandard(s) => standard_budget(s, &mut b, true)?,
        GoDriverOutputDataV1::Map(m) => {
            b.nodes(1)?;
            for (k, v) in m {
                b.string(k)?;
                match v {
                    GoErrorFieldDataV1::Json(v) => {
                        b.value_with_string_limit(v, 1, MAX_FINISH_BYTES)?
                    }
                    GoErrorFieldDataV1::Bytes(v) => {
                        b.nodes(1)?;
                        b.bytes(v.len())?;
                    }
                    GoErrorFieldDataV1::RawJson(s) => {
                        b.raw_with_string_limit(s, 1, true, MAX_FINISH_BYTES)?
                    }
                }
            }
        }
    }
    Ok(())
}
fn standard_budget(
    s: &StandardErrorFieldsV1,
    b: &mut Budget,
    tolerate: bool,
) -> Result<(), ErrorDataError> {
    for s in [&s.error, &s.name, &s.message, &s.stack] {
        b.string(s)?;
    }
    b.nodes(4 + usize::from(!s.stack.is_empty()))?;
    if let Some(s) = &s.cause_raw {
        b.raw(s, 1, tolerate)?;
    }
    Ok(())
}
fn quote_len(s: &str) -> usize {
    2 + s
        .chars()
        .map(|c| match c {
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => 6,
            c if c < ' ' => 6,
            c => c.len_utf8(),
        })
        .sum::<usize>()
}
fn value_len(v: &Value) -> Result<usize, ErrorDataError> {
    Ok(match v {
        Value::String(s) => quote_len(s),
        Value::Array(a) => {
            2 + a
                .iter()
                .map(value_len)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .sum::<usize>()
                + a.len().saturating_sub(1)
        }
        Value::Object(o) => {
            2 + o
                .iter()
                .map(|(k, v)| Ok(quote_len(k) + 1 + value_len(v)?))
                .collect::<Result<Vec<_>, ErrorDataError>>()?
                .into_iter()
                .sum::<usize>()
                + o.len().saturating_sub(1)
        }
        _ => go_json(v)
            .map_err(|_| ErrorDataError::UnsupportedGoValue)?
            .len(),
    })
}
struct Wire {
    text: String,
    limit: usize,
}
impl Wire {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
        }
    }
    fn put(&mut self, s: &str) -> Result<(), ErrorDataError> {
        if self
            .text
            .len()
            .checked_add(s.len())
            .is_none_or(|n| n > self.limit)
        {
            return Err(ErrorDataError::ErrorWireOversize);
        }
        let needed = self.text.len() + s.len();
        if needed > self.text.capacity() {
            let capacity = needed
                .max(self.text.capacity().saturating_mul(2))
                .min(self.limit);
            self.text.reserve_exact(capacity - self.text.len());
        }
        self.text.push_str(s);
        Ok(())
    }
    fn quoted(&mut self, s: &str) -> Result<(), ErrorDataError> {
        if quote_len(s) > self.limit - self.text.len() {
            return Err(ErrorDataError::ErrorWireOversize);
        }
        self.put(
            &go_json(&Value::String(s.to_owned()))
                .map_err(|_| ErrorDataError::UnsupportedGoValue)?,
        )
    }
    fn value(&mut self, v: &Value) -> Result<(), ErrorDataError> {
        if value_len(v)? > self.limit - self.text.len() {
            return Err(ErrorDataError::ErrorWireOversize);
        }
        self.put(&go_json(v).map_err(|_| ErrorDataError::UnsupportedGoValue)?)
    }
    fn raw(&mut self, s: &str) -> Result<(), ErrorDataError> {
        self.raw_with_string_limit(s, STRING)
    }
    fn raw_with_string_limit(&mut self, s: &str, max_string: usize) -> Result<(), ErrorDataError> {
        raw_profile_with_string_limit(s, 0, max_string)?;
        let c = json::compact_bounded(s.as_bytes(), self.limit - self.text.len())
            .map_err(|_| ErrorDataError::InvalidErrorRaw)?;
        if c.oversized {
            return Err(ErrorDataError::ErrorWireOversize);
        }
        self.put(std::str::from_utf8(&c.bytes).map_err(|_| ErrorDataError::UnsupportedUnicode)?)
    }
    fn field(&mut self, key: &str, first: &mut bool) -> Result<(), ErrorDataError> {
        if !*first {
            self.put(",")?;
        }
        *first = false;
        self.quoted(key)?;
        self.put(":")
    }
}
impl TerminalErrorDataV1 {
    pub fn from_standard_fields(s: StandardErrorFieldsV1) -> Result<Self, ErrorDataError> {
        Budget::default().standard_bytes(&s)?;
        standard_budget(&s, &mut Budget::default(), false)?;
        let mut w = Wire::new(MAX_EVENT_BYTES);
        w.put("{")?;
        let mut first = true;
        for (key, v) in [
            ("error", &s.error),
            ("name", &s.name),
            ("message", &s.message),
        ] {
            w.field(key, &mut first)?;
            w.quoted(v)?;
        }
        if !s.stack.is_empty() {
            w.field("stack", &mut first)?;
            w.quoted(&s.stack)?;
        }
        if let Some(c) = &s.cause_raw {
            w.field("cause", &mut first)?;
            w.raw(c)?;
        }
        w.put("}")?;
        Ok(Self {
            encoding: TerminalErrorEncodingV1::GoStandardError,
            wire: w.text,
        })
    }
    pub fn from_user_fields(s: UserErrorFieldsV1) -> Result<Self, ErrorDataError> {
        Budget::default().fields_bytes(
            [s.name.as_str(), s.message.as_str(), s.stack.as_str()],
            [s.data_raw.as_deref(), s.cause_raw.as_deref()]
                .into_iter()
                .flatten(),
        )?;
        let mut b = Budget::default();
        b.nodes(3 + usize::from(!s.stack.is_empty()) + usize::from(s.no_retry))?;
        for s in [&s.name, &s.message, &s.stack] {
            b.string(s)?;
        }
        for s in [&s.data_raw, &s.cause_raw].into_iter().flatten() {
            b.raw(s, 1, false)?;
        }
        let mut w = Wire::new(MAX_EVENT_BYTES);
        w.put("{")?;
        let mut first = true;
        for (key, v) in [("name", &s.name), ("message", &s.message)] {
            w.field(key, &mut first)?;
            w.quoted(v)?;
        }
        if !s.stack.is_empty() {
            w.field("stack", &mut first)?;
            w.quoted(&s.stack)?;
        }
        if let Some(v) = &s.data_raw {
            w.field("data", &mut first)?;
            w.raw(v)?;
        }
        if s.no_retry {
            w.field("noRetry", &mut first)?;
            w.put("true")?;
        }
        if let Some(v) = &s.cause_raw {
            w.field("cause", &mut first)?;
            w.raw(v)?;
        }
        w.put("}")?;
        Ok(Self {
            encoding: TerminalErrorEncodingV1::GoUserError,
            wire: w.text,
        })
    }
    pub fn encoding(&self) -> TerminalErrorEncodingV1 {
        self.encoding
    }
    pub fn publication_json(&self) -> &str {
        &self.wire
    }
    /// The error's string fields as an untyped terminal `error_json`: the
    /// object Go publishes in function.finished `error` once
    /// functionFinishedData.Map (fatih/structs) has turned the struct into a
    /// map, i.e. sorted keys and Go string escaping. Non-string members (a
    /// StandardError cause, a UserError data/noRetry) are left out: the
    /// untyped projection admits only string fields.
    pub fn string_fields_json(&self) -> Result<String, ErrorDataError> {
        let Value::Object(mut fields) =
            serde_json::from_str(&self.wire).map_err(|_| ErrorDataError::InvalidErrorRaw)?
        else {
            return Err(ErrorDataError::UnsupportedGoValue);
        };
        fields.retain(|_, v| v.is_string());
        go_json(&Value::Object(fields)).map_err(|_| ErrorDataError::UnsupportedGoValue)
    }
    pub(super) fn reload(kind: TerminalErrorEncodingV1, raw: &str) -> Result<Self, TerminalError> {
        let read = || -> Result<Self, ErrorDataError> {
            raw_profile(raw, 0)?;
            let mut f = fields(raw)?;
            let mut string = |key| -> Result<String, ErrorDataError> {
                f.remove(key)
                    .ok_or(ErrorDataError::UnsupportedGoValue)
                    .and_then(decoded_string)
            };
            let name = string("name")?;
            let message = string("message")?;
            let stack = f
                .remove("stack")
                .map(decoded_string)
                .transpose()?
                .unwrap_or_default();
            match kind {
                TerminalErrorEncodingV1::GoStandardError => {
                    let error = f
                        .remove("error")
                        .ok_or(ErrorDataError::UnsupportedGoValue)
                        .and_then(decoded_string)?;
                    let cause_raw = f.remove("cause").map(str::to_owned);
                    if !f.is_empty() {
                        return Err(ErrorDataError::UnsupportedGoValue);
                    }
                    Self::from_standard_fields(StandardErrorFieldsV1 {
                        error,
                        name,
                        message,
                        stack,
                        cause_raw,
                    })
                }
                TerminalErrorEncodingV1::GoUserError => {
                    let data_raw = f.remove("data").map(str::to_owned);
                    let cause_raw = f.remove("cause").map(str::to_owned);
                    let no_retry = f
                        .remove("noRetry")
                        .map(|s| {
                            serde_json::from_str::<bool>(s)
                                .map_err(|_| ErrorDataError::UnsupportedGoValue)
                        })
                        .transpose()?
                        .unwrap_or(false);
                    if !f.is_empty() {
                        return Err(ErrorDataError::UnsupportedGoValue);
                    }
                    Self::from_user_fields(UserErrorFieldsV1 {
                        name,
                        message,
                        stack,
                        data_raw,
                        no_retry,
                        cause_raw,
                    })
                }
            }
        };
        let data = read().map_err(|e| match e {
            ErrorDataError::UnsupportedGoValue => TerminalError::UnsupportedRepresentation,
            other => TerminalError::ErrorData(other),
        })?;
        if data.wire != raw {
            return Err(TerminalError::NonCanonical);
        }
        Ok(data)
    }
}
fn base64(bytes: &[u8], limit: usize) -> Result<String, ErrorDataError> {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let length = bytes
        .len()
        .checked_add(2)
        .and_then(|n| (n / 3).checked_mul(4))
        .ok_or(ErrorDataError::ErrorWireOversize)?;
    if length + 2 > limit {
        return Err(ErrorDataError::ErrorWireOversize);
    }
    let mut out = String::with_capacity(length);
    for b in bytes.chunks(3) {
        let n = ((b[0] as u32) << 16)
            | ((b.get(1).copied().unwrap_or(0) as u32) << 8)
            | b.get(2).copied().unwrap_or(0) as u32;
        for shift in [18, 12] {
            out.push(ALPHABET[((n >> shift) & 63) as usize] as char);
        }
        out.push(if b.len() > 1 {
            ALPHABET[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if b.len() > 2 {
            ALPHABET[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    Ok(out)
}
#[derive(Clone, Copy)]
enum Field<'a> {
    Json(&'a Value),
    Bytes(&'a [u8]),
    Raw(&'a str),
}
impl<'a> From<&'a GoErrorFieldDataV1> for Field<'a> {
    fn from(v: &'a GoErrorFieldDataV1) -> Self {
        match v {
            GoErrorFieldDataV1::Json(v) => Self::Json(v),
            GoErrorFieldDataV1::Bytes(v) => Self::Bytes(v),
            GoErrorFieldDataV1::RawJson(v) => Self::Raw(v),
        }
    }
}
fn marshal_field(w: &mut Wire, f: Field<'_>) -> Result<(), ErrorDataError> {
    match f {
        Field::Json(v) => w.value(v),
        Field::Raw(s) => w.raw(s),
        Field::Bytes(b) => w.quoted(&base64(b, w.limit - w.text.len())?),
    }
}
enum Selected<'a> {
    Data(&'a BTreeMap<String, GoErrorFieldDataV1>),
    Borrowed(&'a Map<String, Value>),
    Owned(Map<String, Value>),
}
impl Selected<'_> {
    fn get(&self, k: &str) -> Option<Field<'_>> {
        match self {
            Self::Data(m) => m.get(k).map(Field::from),
            Self::Borrowed(m) => m.get(k).map(Field::Json),
            Self::Owned(m) => m.get(k).map(Field::Json),
        }
    }
}
// Q1 is a spelling preflight only; decoding is delegated to existing serde JSON.
fn common_quote(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 1;
    while i < b.len() {
        match b[i] {
            b'"' => return i == b.len() - 1,
            0..=31 => return false,
            b'\\' => {
                i += 1;
                match b.get(i) {
                    Some(b'"' | b'\\' | b'b' | b'f' | b'n' | b'r' | b't') => i += 1,
                    Some(b'u') => {
                        let Some(u) = b.get(i + 1..i + 5).and_then(hex4) else {
                            return false;
                        };
                        if (0xd800..=0xdfff).contains(&u) {
                            return false;
                        }
                        i += 5;
                    }
                    _ => return false,
                }
            }
            _ => i += s[i..].chars().next().unwrap().len_utf8(),
        }
    }
    false
}
fn decoded_map(s: &str) -> Result<Option<Map<String, Value>>, ErrorDataError> {
    match raw_profile(s, 0) {
        Err(ErrorDataError::InvalidErrorRaw) => return Ok(None),
        Err(e) => return Err(e),
        Ok(_) => {}
    }
    let v: Value =
        serde_json::from_str(s).map_err(|_| ErrorDataError::PartialGoDecodeUnsupported)?;
    Ok(match v {
        Value::Object(m) => Some(m),
        Value::Null => Some(Map::new()),
        _ => None,
    })
}
fn carrier(bytes: &[u8]) -> Result<Option<Map<String, Value>>, ErrorDataError> {
    if bytes.len() > 32768 {
        return Ok(None);
    }
    let s = std::str::from_utf8(bytes).map_err(|_| ErrorDataError::UnsupportedUnicode)?;
    let first = bytes.first();
    let last = bytes.last();
    if matches!(first, Some(b'\'' | b'`')) {
        return Err(ErrorDataError::UnsupportedInnerQuote);
    }
    if first == Some(&b'"') && !last.is_some_and(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
        if !common_quote(s) {
            return Err(ErrorDataError::UnsupportedInnerQuote);
        }
        string_len(s)?;
        let decoded: String =
            serde_json::from_str(s).map_err(|_| ErrorDataError::UnsupportedInnerQuote)?;
        return decoded_map(&decoded);
    }
    decoded_map(s)
}
pub fn standard_error_from_driver_data(
    err: Option<&str>,
    output: &GoDriverOutputDataV1,
) -> Result<TerminalErrorDataV1, ErrorDataError> {
    preflight(output, err)?;
    let mut ret = StandardErrorFieldsV1 {
        error: DEFAULT.into(),
        name: "Error".into(),
        message: DEFAULT.into(),
        stack: String::new(),
        cause_raw: None,
    };
    let outer = match output {
        GoDriverOutputDataV1::Map(m) => Some(Selected::Data(m)),
        GoDriverOutputDataV1::RawJson(s) => decoded_map(s)?.map(Selected::Owned),
        GoDriverOutputDataV1::Text(s) if !s.is_empty() => {
            ret.message = s.clone();
            None
        }
        GoDriverOutputDataV1::Bytes(b) if !b.is_empty() => {
            if b.len() > STRING {
                return Err(ErrorDataError::StringLimit);
            }
            ret.message = std::str::from_utf8(b)
                .map_err(|_| ErrorDataError::UnsupportedUnicode)?
                .to_owned();
            None
        }
        _ => None,
    };
    if let Some(outer) = outer {
        let mut inner = None;
        for key in ["error", "body"] {
            match outer.get(key) {
                Some(Field::Json(Value::Object(m))) => {
                    inner = Some(Selected::Borrowed(m));
                    break;
                }
                Some(Field::Raw(s)) => {
                    if let Some(m) = carrier(s.as_bytes())? {
                        inner = Some(Selected::Owned(m));
                        break;
                    }
                }
                Some(Field::Json(Value::String(s))) => {
                    if let Some(m) = carrier(s.as_bytes())? {
                        inner = Some(Selected::Owned(m));
                        break;
                    }
                }
                Some(Field::Bytes(b)) => {
                    if let Some(m) = carrier(b)? {
                        inner = Some(Selected::Owned(m));
                        break;
                    }
                }
                _ => {}
            }
        }
        let selected = inner.as_ref().unwrap_or(&outer);
        for (key, target) in [
            ("error", &mut ret.error),
            ("name", &mut ret.name),
            ("message", &mut ret.message),
            ("stack", &mut ret.stack),
        ] {
            if let Some(Field::Json(Value::String(s))) = selected.get(key)
                && !s.is_empty()
            {
                *target = s.clone();
            }
        }
        if let Some(f) = selected.get("cause") {
            let mut w = Wire::new(MAX_EVENT_BYTES);
            match marshal_field(&mut w, f) {
                Ok(()) => ret.cause_raw = Some(w.text),
                Err(ErrorDataError::InvalidErrorRaw) => {}
                Err(e) => return Err(e),
            }
        }
    }
    if let Some(err) = err {
        if ret.error == DEFAULT {
            ret.error = err.into();
        }
        if ret.message == DEFAULT {
            ret.message = err.into();
        }
    }
    TerminalErrorDataV1::from_standard_fields(ret)
}
pub fn history_result_output_from_driver_data(
    err: Option<&str>,
    output: &GoDriverOutputDataV1,
) -> Result<TerminalOutputV1, TerminalError> {
    preflight(output, err).map_err(TerminalError::ErrorData)?;
    if matches!(output, GoDriverOutputDataV1::Nil) {
        return if let Some(s) = err.filter(|s| !s.is_empty()) {
            Ok(TerminalOutputV1::Text(s.into()))
        } else {
            Ok(TerminalOutputV1::Empty)
        };
    }
    if let GoDriverOutputDataV1::Text(s) = output {
        if s.len() > MAX_FINISH_BYTES {
            return Err(TerminalError::FinishOversize);
        }
        return Ok(TerminalOutputV1::Text(s.clone()));
    }
    let encode = || -> Result<String, ErrorDataError> {
        let mut w = Wire::new(MAX_FINISH_BYTES);
        match output {
            GoDriverOutputDataV1::RawJson(s) => w.raw_with_string_limit(s, MAX_FINISH_BYTES)?,
            GoDriverOutputDataV1::Bytes(b) => marshal_field(&mut w, Field::Bytes(b))?,
            GoDriverOutputDataV1::OtherJson(v) => w.value(v)?,
            GoDriverOutputDataV1::TypedStandard(s) => {
                w.put(TerminalErrorDataV1::from_standard_fields(s.clone())?.publication_json())?
            }
            GoDriverOutputDataV1::Map(m) => {
                w.put("{")?;
                let mut first = true;
                for (k, v) in m {
                    w.field(k, &mut first)?;
                    marshal_field(&mut w, v.into())?;
                }
                w.put("}")?;
            }
            _ => unreachable!(),
        }
        Ok(w.text)
    };
    let raw = encode().map_err(|e| match e {
        ErrorDataError::ErrorWireOversize => TerminalError::FinishOversize,
        ErrorDataError::InvalidErrorRaw => {
            TerminalError::ErrorData(ErrorDataError::InvalidResultRaw)
        }
        e => TerminalError::ErrorData(e),
    })?;
    if matches!(output, GoDriverOutputDataV1::Map(m) if m.values().all(|v| !matches!(v, GoErrorFieldDataV1::RawJson(_))))
    {
        Ok(TerminalOutputV1::Object(raw))
    } else {
        Ok(TerminalOutputV1::RawJson(raw))
    }
}
// The new path preflights materialized source/output before cloning/encoding it.
pub(super) fn projection_preflight(input: &super::ProjectionInputV1) -> Result<(), TerminalError> {
    projection_parts(
        &input.event,
        &input.output,
        &input.function_slug,
        &input.parent_run_id,
    )
}
pub(super) fn binding_preflight(
    binding: &super::TerminalBinding,
    output: &TerminalOutputV1,
) -> Result<(), TerminalError> {
    projection_parts(
        &binding.event,
        output,
        &binding.slug,
        &binding.identity.run_id,
    )
}
fn projection_parts(
    event: &super::ProjectionEventV1,
    output: &TerminalOutputV1,
    slug: &str,
    parent: &str,
) -> Result<(), TerminalError> {
    let mut b = Budget::default();
    for v in [&event.data, &event.user].into_iter().flatten() {
        b.value(v, 0).map_err(TerminalError::ErrorData)?;
    }
    for s in [
        event.id.as_str(),
        event.name.as_str(),
        event.v.as_str(),
        slug,
        parent,
    ] {
        b.string(s).map_err(TerminalError::ErrorData)?;
    }
    match output {
        TerminalOutputV1::Text(s) | TerminalOutputV1::Object(s) | TerminalOutputV1::RawJson(s) => {
            if s.len() > MAX_FINISH_BYTES {
                return Err(TerminalError::FinishOversize);
            }
            b.bytes(s.len()).map_err(TerminalError::ErrorData)?;
        }
        _ => {}
    }
    Ok(())
}

// Count the real serde envelope before allocating its full output on the new path.
pub(super) fn payload_budget(payload: &super::TerminalPayloadV1) -> Result<(), TerminalError> {
    struct Count {
        bytes: usize,
        oversized: bool,
    }
    impl std::io::Write for Count {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            if self
                .bytes
                .checked_add(b.len())
                .is_none_or(|n| n > super::MAX_TERMINAL_BYTES)
            {
                self.oversized = true;
                return Err(std::io::Error::other("terminal payload budget"));
            }
            self.bytes += b.len();
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count {
        bytes: 0,
        oversized: false,
    };
    let result = serde_json::to_writer(&mut count, payload);
    if count.oversized {
        return Err(TerminalError::PayloadOversize);
    }
    result.map_err(|_| TerminalError::InvalidData)
}
