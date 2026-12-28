//! `POST /invoke/{slug}` from Go `pkg/api/api.go`: create an
//! `inngest/function.invoked` event for a registered function ID or slug.

use axum::{
    body::Bytes,
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

use crate::{AppState, intake};

#[derive(Serialize)]
struct InvokeResponse {
    id: String,
    status: u16,
}

#[derive(Serialize)]
struct PublicError<'a> {
    error: &'a str,
    data: (),
    status: u16,
}

fn json_line(status: StatusCode, body: String) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        body + "\n",
    )
        .into_response()
}

fn public_error(status: StatusCode, message: &str) -> Response {
    json_line(
        status,
        serde_json::to_string(&PublicError {
            error: message,
            data: (),
            status: status.as_u16(),
        })
        .expect("an invocation error is serializable"),
    )
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Go `url.QueryUnescape`: `+` is a space and malformed percent escapes fail.
fn query_unescape(raw: &str) -> Result<String, ()> {
    let mut decoded = Vec::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut offset = 0;
    while offset < bytes.len() {
        match bytes[offset] {
            b'+' => {
                decoded.push(b' ');
                offset += 1;
            }
            b'%' => {
                let (Some(high), Some(low)) = (
                    bytes.get(offset + 1).and_then(|byte| hex_digit(*byte)),
                    bytes.get(offset + 2).and_then(|byte| hex_digit(*byte)),
                ) else {
                    return Err(());
                };
                decoded.push(high << 4 | low);
                offset += 3;
            }
            byte => {
                decoded.push(byte);
                offset += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| ())
}

pub(crate) async fn invoke(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(raw_slug) = uri.path().strip_prefix("/invoke/") else {
        return public_error(StatusCode::BAD_REQUEST, "Function slug is required");
    };
    if raw_slug.is_empty() {
        return public_error(StatusCode::BAD_REQUEST, "Function slug is required");
    }
    let slug = match query_unescape(raw_slug) {
        Ok(slug) => slug,
        Err(()) => {
            return public_error(StatusCode::BAD_REQUEST, "Unable to decode function slug");
        }
    };
    let seed = headers
        .get(intake::EVENT_ID_SEED_HEADER)
        .and_then(|value| value.to_str().ok());
    match intake::invoke(
        &state.db,
        seed,
        &slug,
        &body,
        state.direct_keyspace.is_some(),
        None,
        None,
    )
    .await
    {
        Ok(id) => json_line(
            StatusCode::OK,
            serde_json::to_string(&InvokeResponse { id, status: 200 })
                .expect("an invocation response is serializable"),
        ),
        Err(error) => {
            let status =
                StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            public_error(status, &error.message)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::query_unescape;

    #[test]
    fn slug_decoding_follows_go_query_unescape() {
        assert_eq!(
            query_unescape("my+function%2Fpart").unwrap(),
            "my function/part"
        );
        assert_eq!(query_unescape("%252F").unwrap(), "%2F");
        assert!(query_unescape("bad%2").is_err());
    }
}
