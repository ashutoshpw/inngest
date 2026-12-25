//! Go `pkg/eventstream.ParseStream`: splits an event API body into the JSON of
//! each event. JSON objects and arrays are recognised by their first byte
//! whatever the content type; otherwise multipart and urlencoded forms become
//! one object of string arrays.

use std::collections::BTreeMap;

use axum::body::{Body, Bytes};
use serde_json::value::RawValue;

/// Go `consts.MaxEvents`.
pub(crate) const MAX_EVENTS: usize = 5_000;
/// Go `consts.AbsoluteMaxEventSize`, the event API's per-event limit.
pub(crate) const MAX_EVENT_SIZE: usize = 3 * 1024 * 1024;
/// Go `eventstream.ErrInvalidRequestBody`.
const INVALID_BODY: &str = "Request body must contain an event object or an array of event objects";

/// The events read before the body failed to parse, and that failure. Go
/// streams events to their handler as they are read, so those are handled.
pub(crate) struct Parsed {
    pub(crate) items: Vec<Bytes>,
    pub(crate) error: Option<String>,
}

pub(crate) async fn parse(body: &Bytes, content_type: &str, max_size: usize) -> Parsed {
    let mut items = Vec::new();
    let start = skip_space(body, 0);
    let result = match body.get(start) {
        None => Ok(()),
        Some(b'{') => push(&mut items, body.slice(start..), max_size),
        Some(b'[') => parse_array(&mut items, body, start + 1, max_size),
        Some(_) => parse_form(&mut items, body.slice(start..), content_type, max_size).await,
    };
    Parsed {
        items,
        error: result.err(),
    }
}

fn skip_space(body: &[u8], mut at: usize) -> usize {
    while matches!(body.get(at), Some(b' ' | b'\t' | b'\r' | b'\n')) {
        at += 1;
    }
    at
}

fn push(items: &mut Vec<Bytes>, item: Bytes, max_size: usize) -> Result<(), String> {
    if item.len() > max_size {
        return Err(format!(
            "Event is over the max size: Max {max_size} bytes / Size {} bytes",
            item.len()
        ));
    }
    items.push(item);
    Ok(())
}

/// Go reads elements while `Decoder.More`, which ends at `]`, `}` or the end of
/// the body, so what follows the last element is not checked.
fn parse_array(
    items: &mut Vec<Bytes>,
    body: &Bytes,
    mut at: usize,
    max_size: usize,
) -> Result<(), String> {
    loop {
        at = skip_space(body, at);
        if matches!(body.get(at), None | Some(b']' | b'}')) {
            return Ok(());
        }
        if items.len() == MAX_EVENTS {
            return Err(format!(
                "Cannot have more than {MAX_EVENTS} events in a batch"
            ));
        }
        if !items.is_empty() {
            if body[at] != b',' {
                return Err("expected comma after array element".into());
            }
            at = skip_space(body, at + 1);
        }
        let mut values = serde_json::Deserializer::from_slice(&body[at..]).into_iter::<&RawValue>();
        let value = values
            .next()
            .ok_or("unexpected EOF")?
            .map_err(|error| error.to_string())?;
        let length = value.get().len();
        push(items, body.slice(at..at + length), max_size)?;
        at += length;
    }
}

async fn parse_form(
    items: &mut Vec<Bytes>,
    body: Bytes,
    content_type: &str,
    max_size: usize,
) -> Result<(), String> {
    let media_type = content_type.split(';').next().unwrap_or_default().trim();
    let fields = if media_type.eq_ignore_ascii_case("multipart/form-data") {
        multipart_fields(body, content_type).await?
    } else if media_type.eq_ignore_ascii_case("application/x-www-form-urlencoded") {
        urlencoded_fields(&body)?
    } else {
        return Err(INVALID_BODY.into());
    };
    let object = serde_json::to_vec(&fields).map_err(|error| error.to_string())?;
    push(items, object.into(), max_size)
}

type Fields = BTreeMap<String, Vec<String>>;

async fn multipart_fields(body: Bytes, content_type: &str) -> Result<Fields, String> {
    let fail = |error: multer::Error| error.to_string();
    let boundary = multer::parse_boundary(content_type).map_err(fail)?;
    let mut parts = multer::Multipart::new(Body::from(body).into_data_stream(), boundary);
    let mut fields = Fields::new();
    while let Some(part) = parts.next_field().await.map_err(fail)? {
        let name = part.name().unwrap_or_default().to_owned();
        let data = part.bytes().await.map_err(fail)?;
        if !name.is_empty() {
            fields
                .entry(name)
                .or_default()
                .push(String::from_utf8_lossy(&data).into_owned());
        }
    }
    Ok(fields)
}

/// Go `url.ParseQuery`, which rejects what `form_urlencoded` lets through.
fn urlencoded_fields(body: &[u8]) -> Result<Fields, String> {
    if body.contains(&b';') {
        return Err("invalid semicolon separator in query".into());
    }
    for (at, _) in body.iter().enumerate().filter(|(_, byte)| **byte == b'%') {
        let escape = body.get(at + 1..at + 3);
        if !escape.is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit)) {
            let shown = &body[at..body.len().min(at + 3)];
            return Err(format!(
                "invalid URL escape {:?}",
                String::from_utf8_lossy(shown)
            ));
        }
    }
    let mut fields = Fields::new();
    for (name, value) in url::form_urlencoded::parse(body) {
        fields
            .entry(name.into_owned())
            .or_default()
            .push(value.into_owned());
    }
    Ok(fields)
}

#[cfg(test)]
mod tests;
