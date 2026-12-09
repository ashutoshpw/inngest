// Bounded net/url + util.NormalizeAppURL compatibility for SDK registration.
// Keep the original path escaping (including escaped slashes and dot segments):
// a WHATWG URL round trip would change the persisted URI and function identity.
pub(super) fn normalize(input: &str) -> Result<String, &'static str> {
    if input.bytes().any(|byte| byte < b' ' || byte == 0x7f) {
        return Err("SDK URL must not contain control characters");
    }
    let (scheme, rest) = input
        .split_once("://")
        .ok_or("SDK URL must be an absolute URL")?;
    let scheme = scheme.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "https" | "ws" | "wss") {
        return Err("SDK URL uses an unsupported scheme");
    }
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    // The Go parser accepts more authority forms. Fail closed until their parse,
    // serialization and identity behavior have independent M4 coverage.
    if authority.contains(['@', '[', ']', '%']) {
        return Err("M1 does not support userinfo, IPv6 or escaped URL hosts");
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => (host, Some(port)),
        Some(_) => return Err("SDK URL port must contain digits only"),
        None => (authority, None),
    };
    if host.is_empty()
        || !host.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'.' | b'-' | b'_' | b'~')
                || byte >= 0x80
        })
    {
        return Err("M1 requires a nonempty DNS-style URL host");
    }
    let mut normalized = format!("{scheme}://");
    let normalized_host = if port.is_some() && matches!(host, "localhost" | "127.0.0.1" | "0.0.0.0")
    {
        "localhost"
    } else {
        host
    };
    for byte in normalized_host.bytes() {
        if byte >= 0x80 {
            push_escape(&mut normalized, byte);
        } else {
            normalized.push(char::from(byte));
        }
    }
    if let Some(port) = port {
        let default = (port == "80" && matches!(scheme.as_str(), "http" | "ws"))
            || (port == "443" && matches!(scheme.as_str(), "https" | "wss"));
        if !port.is_empty() && !default {
            normalized.push(':');
            normalized.push_str(port);
        }
    }
    let (tail, fragment) = match rest[authority_end..].split_once('#') {
        Some((tail, fragment)) => (tail, Some(fragment)),
        None => (&rest[authority_end..], None),
    };
    let (path, raw_query) = match tail.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (tail, None),
    };
    normalized.push_str(&escaped_path_or_fragment(path, false)?);
    let mut query = Vec::new();
    for pair in raw_query.unwrap_or_default().split('&') {
        // net/url.Query discards malformed pairs while retaining valid siblings.
        if pair.is_empty() || pair.contains(';') {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let (Some(key), Some(value)) = (unescape(key, true), unescape(value, true)) else {
            continue;
        };
        if key != b"probe" && key != b"deployId" {
            query.push((key, value));
        }
    }
    // Go Values.Encode sorts keys, retaining the input order of repeated values.
    query.sort_by(|left, right| left.0.cmp(&right.0));
    if !query.is_empty() || raw_query == Some("") {
        normalized.push('?');
        for (index, (key, value)) in query.iter().enumerate() {
            if index > 0 {
                normalized.push('&');
            }
            push_query_component(&mut normalized, key);
            normalized.push('=');
            push_query_component(&mut normalized, value);
        }
    }
    if let Some(fragment) = fragment.filter(|fragment| !fragment.is_empty()) {
        normalized.push('#');
        normalized.push_str(&escaped_path_or_fragment(fragment, true)?);
    }
    Ok(normalized)
}

fn unescape(input: &str, query: bool) -> Option<Vec<u8>> {
    let mut decoded = Vec::with_capacity(input.len());
    let mut bytes = input.bytes();
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'%' => {
                let high = char::from(bytes.next()?).to_digit(16)?;
                let low = char::from(bytes.next()?).to_digit(16)?;
                (high * 16 + low) as u8
            }
            b'+' if query => b' ',
            byte => byte,
        });
    }
    Some(decoded)
}

fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
}

fn path_or_fragment_allowed(byte: u8, fragment: bool) -> bool {
    unreserved(byte) || b"$&+,:;=/@".contains(&byte) || (fragment && b"?!()*".contains(&byte))
}

fn escaped_path_or_fragment(input: &str, fragment: bool) -> Result<String, &'static str> {
    let decoded = unescape(input, false).ok_or("SDK URL contains invalid percent escaping")?;
    // Go uses RawPath/RawFragment when it is a valid encoding of the decoded
    // bytes; otherwise it escapes the entire decoded component with Go's rules.
    if input
        .bytes()
        .all(|byte| path_or_fragment_allowed(byte, fragment) || b"!$&'()*+,:;=@[]%".contains(&byte))
    {
        return Ok(input.to_owned());
    }
    let mut escaped = String::new();
    for byte in decoded {
        if path_or_fragment_allowed(byte, fragment) {
            escaped.push(char::from(byte));
        } else {
            push_escape(&mut escaped, byte);
        }
    }
    Ok(escaped)
}

fn push_query_component(output: &mut String, input: &[u8]) {
    for &byte in input {
        if unreserved(byte) {
            output.push(char::from(byte));
        } else if byte == b' ' {
            output.push('+');
        } else {
            push_escape(output, byte);
        }
    }
}

fn push_escape(output: &mut String, byte: u8) {
    const HEX: &[u8] = b"0123456789ABCDEF";
    output.push('%');
    output.push(char::from(HEX[usize::from(byte >> 4)]));
    output.push(char::from(HEX[usize::from(byte & 15)]));
}
