//! Go `net/url` (`Parse`, `URL.String`, `Query`, `Values.Encode`) and
//! `util.NormalizeAppURL`, ported from Go 1.26. Registered URLs are persisted
//! and feed the function's deterministic ID, and no Rust URL crate reproduces
//! Go's parsing and re-serialization (WHATWG parsing lowercases hosts, resolves
//! dot segments and rewrites escapes).

/// Go `url.URL`. Components Go keeps decoded are bytes.
#[derive(Default)]
pub(crate) struct Url {
    pub(crate) scheme: String,
    opaque: String,
    /// Username and, when a `:` was present, password.
    user: Option<(Vec<u8>, Option<Vec<u8>>)>,
    host: Vec<u8>,
    path: Vec<u8>,
    raw_path: String,
    raw_query: String,
    force_query: bool,
    omit_host: bool,
    fragment: Vec<u8>,
    raw_fragment: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Path,
    Host,
    Zone,
    UserPassword,
    QueryComponent,
    Fragment,
}

/// Go `shouldEscape`.
fn should_escape(byte: u8, mode: Encoding) -> bool {
    use Encoding::*;
    if byte.is_ascii_alphanumeric() {
        return false;
    }
    if matches!(mode, Host | Zone) && b"!$&'()*+,;=:[]<>\"".contains(&byte) {
        return false;
    }
    match byte {
        b'-' | b'_' | b'.' | b'~' => return false,
        b'$' | b'&' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?' | b'@' => match mode {
            Path => return byte == b'?',
            UserPassword => return matches!(byte, b'@' | b'/' | b'?' | b':'),
            QueryComponent => return true,
            Fragment => return false,
            Host | Zone => {}
        },
        _ => {}
    }
    !(mode == Fragment && b"!()*".contains(&byte))
}

fn hex(byte: u8) -> Option<u8> {
    char::from(byte).to_digit(16).map(|digit| digit as u8)
}

/// Go `unescape`; `None` is its error.
fn unescape(input: &[u8], mode: Encoding) -> Option<Vec<u8>> {
    use Encoding::*;
    let mut output = Vec::with_capacity(input.len());
    let mut index = 0;
    while index < input.len() {
        let byte = input[index];
        match byte {
            b'%' => {
                let high = hex(*input.get(index + 1)?)?;
                let low = hex(*input.get(index + 2)?)?;
                let value = high << 4 | low;
                let percent = &input[index..index + 3] == b"%25";
                // A host may only percent-encode non-ASCII bytes.
                if mode == Host && high < 8 && !percent {
                    return None;
                }
                if mode == Zone && !percent && value != b' ' && should_escape(value, Host) {
                    return None;
                }
                output.push(value);
                index += 3;
                continue;
            }
            b'+' if mode == QueryComponent => output.push(b' '),
            _ => {
                if matches!(mode, Host | Zone) && byte < 0x80 && should_escape(byte, mode) {
                    return None;
                }
                output.push(byte);
            }
        }
        index += 1;
    }
    Some(output)
}

/// Go `escape`.
fn escape(input: &[u8], mode: Encoding) -> String {
    const HEX: &[u8] = b"0123456789ABCDEF";
    let mut output = String::with_capacity(input.len());
    for &byte in input {
        if byte == b' ' && mode == Encoding::QueryComponent {
            output.push('+');
        } else if should_escape(byte, mode) {
            output.push('%');
            output.push(char::from(HEX[usize::from(byte >> 4)]));
            output.push(char::from(HEX[usize::from(byte & 15)]));
        } else {
            output.push(char::from(byte));
        }
    }
    output
}

/// Go `validEncoded`.
fn valid_encoded(input: &str, mode: Encoding) -> bool {
    input
        .bytes()
        .all(|byte| b"!$&'()*+,;=:@[]%".contains(&byte) || !should_escape(byte, mode))
}

/// Go `getScheme`.
fn scheme_of(raw: &str) -> Option<(&str, &str)> {
    for (index, byte) in raw.bytes().enumerate() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' => {}
            b'0'..=b'9' | b'+' | b'-' | b'.' if index > 0 => {}
            b':' if index == 0 => return None,
            b':' => return Some((&raw[..index], &raw[index + 1..])),
            _ => break,
        }
    }
    Some(("", raw))
}

fn valid_optional_port(port: &str) -> bool {
    port.is_empty()
        || port
            .strip_prefix(':')
            .is_some_and(|digits| digits.bytes().all(|byte| byte.is_ascii_digit()))
}

/// Go `parseHost`: `host[:port]`.
fn parse_host(scheme: &str, host: &str) -> Option<Vec<u8>> {
    match host.rfind('[') {
        Some(0) => {
            let close = host.rfind(']')?;
            let port = &host[close + 1..];
            if !valid_optional_port(port) {
                return None;
            }
            let port = unescape(port.as_bytes(), Encoding::Host)?;
            let name = host.get(1..close)?;
            let name = match name.find("%25") {
                Some(zone) => {
                    let mut address = unescape(&name.as_bytes()[..zone], Encoding::Host)?;
                    address.extend(unescape(&name.as_bytes()[zone..], Encoding::Zone)?);
                    address
                }
                None => unescape(name.as_bytes(), Encoding::Host)?,
            };
            // netip.ParseAddr: only an IPv6 address may be bracketed.
            let text = std::str::from_utf8(&name).ok()?;
            let address = match text.split_once('%') {
                Some((_, "")) => return None,
                Some((address, _)) => address,
                None => text,
            };
            address.parse::<std::net::Ipv6Addr>().ok()?;
            Some([b"[".as_slice(), &name, b"]", &port].concat())
        }
        Some(_) => None,
        None => {
            if let Some(first) = host.find(':') {
                // Go 1.26: only http and https refuse a second colon.
                let colon = if matches!(scheme, "http" | "https") {
                    first
                } else {
                    host.rfind(':')?
                };
                if !valid_optional_port(&host[colon..]) {
                    return None;
                }
            }
            unescape(host.as_bytes(), Encoding::Host)
        }
    }
}

impl Url {
    /// Go `url.Parse`; `None` is its error.
    pub(crate) fn parse(raw: &str) -> Option<Self> {
        let (rest, fragment) = raw.split_once('#').unwrap_or((raw, ""));
        let mut url = Self::parse_without_fragment(rest)?;
        if !fragment.is_empty() {
            url.fragment = unescape(fragment.as_bytes(), Encoding::Fragment)?;
            if escape(&url.fragment, Encoding::Fragment) != fragment {
                url.raw_fragment = fragment.to_owned();
            }
        }
        Some(url)
    }

    fn parse_without_fragment(raw: &str) -> Option<Self> {
        if raw.bytes().any(|byte| byte < b' ' || byte == 0x7f) {
            return None;
        }
        let mut url = Self::default();
        if raw == "*" {
            url.path = b"*".to_vec();
            return Some(url);
        }
        let (scheme, mut rest) = scheme_of(raw)?;
        url.scheme = scheme.to_ascii_lowercase();
        if rest.ends_with('?') && rest.matches('?').count() == 1 {
            url.force_query = true;
            rest = &rest[..rest.len() - 1];
        } else if let Some((before, query)) = rest.split_once('?') {
            url.raw_query = query.to_owned();
            rest = before;
        }
        if !rest.starts_with('/') {
            if !url.scheme.is_empty() {
                url.opaque = rest.to_owned();
                return Some(url);
            }
            if rest.split('/').next().is_some_and(|s| s.contains(':')) {
                return None;
            }
        }
        if (!url.scheme.is_empty() || !rest.starts_with("///")) && rest.starts_with("//") {
            let authority = &rest[2..];
            let (authority, path) =
                authority.split_at(authority.find('/').unwrap_or(authority.len()));
            rest = path;
            match authority.rsplit_once('@') {
                None => url.host = parse_host(&url.scheme, authority)?,
                Some((userinfo, host)) => {
                    url.host = parse_host(&url.scheme, host)?;
                    // Go `validUserinfo`.
                    if !userinfo.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || b"-._:~!$&'()*+,;=%@".contains(&byte)
                    }) {
                        return None;
                    }
                    let decode = |text: &str| unescape(text.as_bytes(), Encoding::UserPassword);
                    url.user = Some(match userinfo.split_once(':') {
                        None => (decode(userinfo)?, None),
                        Some((name, password)) => (decode(name)?, Some(decode(password)?)),
                    });
                }
            }
        } else if !url.scheme.is_empty() && rest.starts_with('/') {
            url.omit_host = true;
        }
        url.path = unescape(rest.as_bytes(), Encoding::Path)?;
        if escape(&url.path, Encoding::Path) != rest {
            url.raw_path = rest.to_owned();
        }
        Some(url)
    }

    /// Go `URL.EscapedPath`.
    fn escaped_path(&self) -> String {
        if !self.raw_path.is_empty()
            && valid_encoded(&self.raw_path, Encoding::Path)
            && unescape(self.raw_path.as_bytes(), Encoding::Path).as_ref() == Some(&self.path)
        {
            return self.raw_path.clone();
        }
        if self.path == b"*" {
            return "*".to_owned();
        }
        escape(&self.path, Encoding::Path)
    }

    fn escaped_fragment(&self) -> String {
        if !self.raw_fragment.is_empty()
            && valid_encoded(&self.raw_fragment, Encoding::Fragment)
            && unescape(self.raw_fragment.as_bytes(), Encoding::Fragment).as_ref()
                == Some(&self.fragment)
        {
            return self.raw_fragment.clone();
        }
        escape(&self.fragment, Encoding::Fragment)
    }

    /// Go `URL.Query` without the pairs it discards, then `Values.Encode`:
    /// keys sorted, repeated values in input order.
    fn encoded_query(&self, without: &[&str]) -> String {
        // Go's default urlmaxqueryparams: past it, no parameter is kept.
        if self.raw_query.split('&').count() > 10_000 {
            return String::new();
        }
        let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = self
            .raw_query
            .split('&')
            .filter(|pair| !pair.is_empty() && !pair.contains(';'))
            .filter_map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                Some((
                    unescape(key.as_bytes(), Encoding::QueryComponent)?,
                    unescape(value.as_bytes(), Encoding::QueryComponent)?,
                ))
            })
            .filter(|(key, _)| !without.iter().any(|name| name.as_bytes() == key))
            .collect();
        pairs.sort_by(|left, right| left.0.cmp(&right.0));
        pairs
            .iter()
            .map(|(key, value)| {
                format!(
                    "{}={}",
                    escape(key, Encoding::QueryComponent),
                    escape(value, Encoding::QueryComponent)
                )
            })
            .collect::<Vec<_>>()
            .join("&")
    }

    /// Go `URL.String`.
    pub(crate) fn serialize(&self) -> String {
        let mut output = String::new();
        if !self.scheme.is_empty() {
            output.push_str(&self.scheme);
            output.push(':');
        }
        if !self.opaque.is_empty() {
            output.push_str(&self.opaque);
        } else {
            let no_authority = self.host.is_empty() && self.user.is_none();
            if !(no_authority && (self.scheme.is_empty() || self.omit_host)) {
                if !self.host.is_empty() || !self.path.is_empty() || self.user.is_some() {
                    output.push_str("//");
                }
                if let Some((name, password)) = &self.user {
                    output.push_str(&escape(name, Encoding::UserPassword));
                    if let Some(password) = password {
                        output.push(':');
                        output.push_str(&escape(password, Encoding::UserPassword));
                    }
                    output.push('@');
                }
                output.push_str(&escape(&self.host, Encoding::Host));
            }
            let path = self.escaped_path();
            if !path.is_empty() && !path.starts_with('/') && !self.host.is_empty() {
                output.push('/');
            }
            if output.is_empty() && path.split('/').next().is_some_and(|s| s.contains(':')) {
                output.push_str("./");
            }
            output.push_str(&path);
        }
        if self.force_query || !self.raw_query.is_empty() {
            output.push('?');
            output.push_str(&self.raw_query);
        }
        if !self.fragment.is_empty() {
            output.push('#');
            output.push_str(&self.escaped_fragment());
        }
        output
    }
}

/// Go `net.SplitHostPort`.
fn split_host_port(hostport: &[u8]) -> Option<(&[u8], &[u8])> {
    let colon = hostport.iter().rposition(|&byte| byte == b':')?;
    let (host, open_from, close_from) = if hostport.first() == Some(&b'[') {
        let end = hostport.iter().position(|&byte| byte == b']')?;
        if end + 1 != colon {
            return None;
        }
        (&hostport[1..end], 1, end + 1)
    } else {
        let host = &hostport[..colon];
        if host.contains(&b':') {
            return None;
        }
        (host, 0, 0)
    };
    if hostport[open_from..].contains(&b'[') || hostport[close_from..].contains(&b']') {
        return None;
    }
    Some((host, &hostport[colon + 1..]))
}

/// Go `util.NormalizeAppURL` (without `forceHTTPS`): drops the SDK's internal
/// query parameters and default ports and spells loopback hosts with a port as
/// `localhost`. A URL Go cannot parse is kept as it is.
pub(crate) fn normalize_app_url(input: &str) -> String {
    let Some(mut url) = Url::parse(input) else {
        return input.to_owned();
    };
    url.raw_query = url.encoded_query(&["deployId", "probe"]);
    if let Some((host, port)) = split_host_port(&url.host) {
        let default = (port == b"80" && matches!(url.scheme.as_str(), "http" | "ws"))
            || (port == b"443" && matches!(url.scheme.as_str(), "https" | "wss"));
        let port = if default { &[][..] } else { port };
        if matches!(host, b"localhost" | b"127.0.0.1" | b"0.0.0.0") {
            url.host = if port.is_empty() {
                b"localhost".to_vec()
            } else {
                [b"localhost:", port].concat()
            };
        } else if port.is_empty() {
            // As Go, which also strips an IPv6 host's brackets here.
            url.host = host.to_vec();
        }
    }
    url.serialize()
}
