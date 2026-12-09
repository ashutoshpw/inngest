/*
* Copyright (C) 1994-2012 Lua.org, PUC-Rio.  All rights reserved.
*
* Permission is hereby granted, free of charge, to any person obtaining
* a copy of this software and associated documentation files (the
* "Software"), to deal in the Software without restriction, including
* without limitation the rights to use, copy, modify, merge, publish,
* distribute, sublicense, and/or sell copies of the Software, and to
* permit persons to whom the Software is furnished to do so, subject to
* the following conditions:
*
* The above copyright notice and this permission notice shall be
* included in all copies or substantial portions of the Software.
*
* THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
* EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
* MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
* IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY
* CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT,
* TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
* SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*/
// CJSON object traversal compatibility for the bounded native metadata schema.
// Algorithm derived from Lua 5.1 lstring.c/ltable.c (Copyright 1994-2012
// Lua.org, PUC-Rio; MIT notice in the upstream lua.h). No Lua runtime needed.
// Valkey 8.0.11 uses the full-string hash loop (step=1). Changes require requalification.
#[derive(Clone)]
pub(crate) enum Value {
    String(String),
    Integer(u32),
    Bool(bool),
    Array(Vec<Value>),
    Object(Vec<(String, Value)>),
}
impl Value {
    pub(crate) fn string(s: impl Into<String>) -> Self {
        Self::String(s.into())
    }
    pub(crate) fn object(fields: Vec<(&str, Value)>) -> Self {
        Self::Object(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
    }
    pub(crate) fn encode(&self) -> String {
        match self {
            Self::String(s) => serde_json::to_string(s).unwrap().replace('/', "\\/"),
            Self::Integer(n) => n.to_string(),
            Self::Bool(v) => v.to_string(),
            Self::Array(a) => format!(
                "[{}]",
                a.iter().map(Self::encode).collect::<Vec<_>>().join(",")
            ),
            Self::Object(o) => {
                let mut table = Table {
                    nodes: vec![],
                    free: 0,
                };
                for (k, v) in o {
                    table.insert(k.clone(), v.clone());
                }
                format!(
                    "{{{}}}",
                    table
                        .nodes
                        .into_iter()
                        .flatten()
                        .map(|n| format!("{}:{}", Self::string(n.key).encode(), n.value.encode()))
                        .collect::<Vec<_>>()
                        .join(",")
                )
            }
        }
    }
}
#[derive(Clone)]
struct Node {
    key: String,
    value: Value,
    next: Option<usize>,
}
struct Table {
    nodes: Vec<Option<Node>>,
    free: usize,
}
fn hash(s: &str) -> usize {
    let mut h = s.len() as u32;
    for b in s.bytes().rev() {
        h ^= (h << 5).wrapping_add(h >> 2).wrapping_add(b as u32);
    }
    h as usize
}
impl Table {
    fn insert(&mut self, key: String, value: Value) {
        if self.nodes.is_empty() || self.nodes.iter().all(Option::is_some) {
            let size = (self.nodes.len() + 1).next_power_of_two();
            let old = std::mem::replace(&mut self.nodes, vec![None; size]);
            self.free = self.nodes.len();
            for n in old.into_iter().rev().flatten() {
                self.insert(n.key, n.value);
            }
        }
        let main = hash(&key) & (self.nodes.len() - 1);
        if let Some(occupant) = self.nodes[main].as_ref() {
            let other = hash(&occupant.key) & (self.nodes.len() - 1);
            let free = loop {
                self.free -= 1;
                if self.nodes[self.free].is_none() {
                    break self.free;
                }
            };
            if other != main {
                let mut prev = other;
                while self.nodes[prev].as_ref().unwrap().next != Some(main) {
                    prev = self.nodes[prev].as_ref().unwrap().next.unwrap();
                }
                self.nodes[prev].as_mut().unwrap().next = Some(free);
                self.nodes[free] = self.nodes[main].take();
            } else {
                let next = self.nodes[main].as_ref().unwrap().next;
                self.nodes[main].as_mut().unwrap().next = Some(free);
                self.nodes[free] = Some(Node { key, value, next });
                return;
            }
        }
        self.nodes[main] = Some(Node {
            key,
            value,
            next: None,
        });
    }
}
