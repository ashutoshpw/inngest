use axum::http::HeaderMap;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

pub fn authorized(headers: &HeaderMap, configured_key: &str) -> bool {
    let Some(header) = headers.get(axum::http::header::AUTHORIZATION) else {
        return false;
    };
    let Ok(value) = header.to_str() else {
        return false;
    };
    let bytes = value.as_bytes();
    // Go authn.TokenFromHeader does not look at the seventh byte.
    if bytes.len() <= 7 || !bytes[..6].eq_ignore_ascii_case(b"BEARER") {
        return false;
    }
    let Some(token) = value.get(7..) else {
        return false;
    };

    let trusted = normalize_key(configured_key);
    let supplied = normalize_key(token);
    if constant_time_equal(supplied.as_bytes(), trusted.as_bytes()) {
        return true;
    }

    hashed_key(trusted)
        .is_some_and(|hashed| constant_time_equal(supplied.as_bytes(), hashed.as_bytes()))
}

pub(crate) fn normalize_key(key: &str) -> &str {
    let Some(remainder) = key.strip_prefix("signkey-") else {
        return key;
    };
    let Some(separator) = remainder.find('-') else {
        return key;
    };
    let prefix = &remainder[..separator];
    if prefix.is_empty()
        || !prefix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return key;
    }
    &remainder[separator + 1..]
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    bool::from(left.ct_eq(right))
}

fn hashed_key(key: &str) -> Option<String> {
    let bytes = key.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let (pairs, _) = bytes.as_chunks::<2>();
    let decoded = pairs
        .iter()
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16)? as u8;
            let low = (pair[1] as char).to_digit(16)? as u8;
            Some((high << 4) | low)
        })
        .collect::<Option<Vec<_>>>()?;
    let digest = Sha256::digest(decoded);
    Some(
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
    )
}

#[cfg(test)]
mod tests {
    use super::authorized;
    use axum::http::{HeaderMap, HeaderValue};

    #[test]
    fn matches_go_bearer_signing_key_and_hashed_key_forms() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_static("Bearer signkey-test-0123456789abcdef"),
        );
        assert!(authorized(&headers, "signkey-test-0123456789abcdef"));

        headers.insert(
            "authorization",
            HeaderValue::from_str(&format!(
                "BEARER {}",
                super::hashed_key("0123456789abcdef").unwrap()
            ))
            .unwrap(),
        );
        assert!(authorized(&headers, "signkey-test-0123456789abcdef"));

        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_static("Bearer signkey-test-0123456789abcdef"),
        );
        assert!(!authorized(&headers, "signkey-test-different"));
    }
}
