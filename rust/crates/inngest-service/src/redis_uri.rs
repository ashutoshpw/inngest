//! Go `connectToOrCreateRedisOption` (pkg/devserver/devserver.go): the
//! `--redis-uri` value, read as rueidis v1.0.68 `ParseURL` reads it.

use percent_encoding::percent_decode_str;
use redis::{
    ConnectionAddr, ConnectionInfo, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo,
};
use std::{path::PathBuf, time::Duration};
use url::Url;

const DEFAULT_PORT: u16 = 6379;

pub(crate) struct RedisUri {
    pub info: ConnectionInfo,
    /// `dial_timeout`, or `write_timeout`: Go stores both in the dial timeout.
    pub connect_timeout: Option<Duration>,
}

/// Errors never repeat the URI, which may hold a password.
fn invalid(reason: &str) -> String {
    format!("error parsing redis uri: {reason}")
}

pub(crate) fn parse(uri: &str) -> Result<RedisUri, String> {
    let url = Url::parse(uri).map_err(|_| invalid("invalid format"))?;
    let tls = match url.scheme() {
        "redis" | "valkey" | "unix" => false,
        "rediss" | "valkeys" => true,
        _ => return Err(invalid("invalid URL scheme")),
    };
    let unix = url.scheme() == "unix";
    let query = |name: &str| {
        url.query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
    };
    // Go follows these into cluster or Sentinel clients; refuse them rather
    // than silently talking to one node.
    if query("addr").is_some() || query("master_set").is_some_and(|set| !set.is_empty()) {
        return Err(invalid(
            "cluster (addr) and Sentinel (master_set) are not supported",
        ));
    }

    let decode = |text: &str| {
        percent_decode_str(text)
            .decode_utf8()
            .map(|text| text.into_owned())
            .map_err(|_| invalid("invalid format"))
    };
    let mut settings = RedisConnectionInfo::default()
        .set_protocol(ProtocolVersion::RESP2)
        .set_skip_set_lib_name();
    let username = decode(url.username())?;
    if !username.is_empty() {
        settings = settings.set_username(username);
    }
    if let Some(password) = url.password() {
        settings = settings.set_password(decode(password)?);
    }

    let database = |text: &str| {
        text.parse::<i64>()
            .map_err(|_| invalid("invalid database number"))
    };
    let mut db = 0;
    if !unix {
        let parts: Vec<&str> = url.path().split('/').collect();
        match parts.len() {
            0 | 1 => {}
            2 => db = database(parts[1])?,
            _ => return Err(invalid("invalid URL path")),
        }
    }
    if let Some(value) = query("db") {
        db = database(&value)?;
    }

    let mut connect_timeout = None;
    for name in ["dial_timeout", "write_timeout"] {
        if let Some(value) = query(name) {
            let nanos =
                crate::batch::go_duration_ns(&value).ok_or_else(|| invalid("invalid timeout"))?;
            // Zero or less leaves the default deadline.
            connect_timeout = u64::try_from(nanos)
                .ok()
                .filter(|nanos| *nanos > 0)
                .map(Duration::from_nanos);
        }
    }

    let mut insecure = false;
    if tls && let Some(value) = query("skip_verify") {
        insecure = match value.as_str() {
            "" | "1" | "t" | "T" | "TRUE" | "true" | "True" => true,
            "0" | "f" | "F" | "FALSE" | "false" | "False" => false,
            _ => return Err(invalid("invalid skip verify")),
        };
    }

    let address = if unix {
        ConnectionAddr::Unix(PathBuf::from(decode(url.path())?))
    } else {
        let host = match url.host() {
            Some(url::Host::Ipv6(address)) => address.to_string(),
            Some(host) => host.to_string(),
            None => String::new(),
        };
        let host = if host.is_empty() {
            "localhost".to_owned()
        } else {
            host
        };
        let port = url.port().unwrap_or(DEFAULT_PORT);
        if tls {
            ConnectionAddr::TcpTls {
                host,
                port,
                insecure,
                tls_params: None,
            }
        } else {
            ConnectionAddr::Tcp(host, port)
        }
    };
    let info = address
        .into_connection_info()
        .map_err(|_| invalid("invalid format"))?
        .set_redis_settings(settings.set_db(db));
    Ok(RedisUri {
        info,
        connect_timeout,
    })
}

#[cfg(test)]
mod tests {
    use super::{RedisUri, parse};
    use redis::ConnectionAddr;
    use std::time::Duration;

    fn ok(uri: &str) -> RedisUri {
        parse(uri).unwrap_or_else(|error| panic!("{uri}: {error}"))
    }

    fn tcp(uri: &str) -> (String, u16) {
        match ok(uri).info.addr() {
            ConnectionAddr::Tcp(host, port) => (host.clone(), *port),
            other => panic!("{uri}: {other:?}"),
        }
    }

    fn tls(uri: &str) -> (String, u16, bool) {
        match ok(uri).info.addr() {
            ConnectionAddr::TcpTls {
                host,
                port,
                insecure,
                ..
            } => (host.clone(), *port, *insecure),
            other => panic!("{uri}: {other:?}"),
        }
    }

    #[test]
    fn defaults_and_remote_hosts() {
        for (uri, host, port) in [
            ("redis://", "localhost", 6379),
            ("redis://localhost:6379", "localhost", 6379),
            ("valkey://cache.internal", "cache.internal", 6379),
            ("redis://10.1.2.3:7000", "10.1.2.3", 7000),
            ("redis://[2001:db8::1]:7000", "2001:db8::1", 7000),
            ("redis://[::1]", "::1", 6379),
        ] {
            assert_eq!(tcp(uri), (host.to_owned(), port), "{uri}");
        }
    }

    #[test]
    fn credentials_are_percent_decoded() {
        let info = ok("redis://app%40team:p%3Aa%2Fss%40@cache.internal").info;
        assert_eq!(info.redis_settings().username(), Some("app@team"));
        assert_eq!(info.redis_settings().password(), Some("p:a/ss@"));
        let info = ok("redis://:secret@cache.internal").info;
        assert_eq!(info.redis_settings().username(), None);
        assert_eq!(info.redis_settings().password(), Some("secret"));
        let info = ok("redis://cache.internal").info;
        assert_eq!(info.redis_settings().password(), None);
    }

    #[test]
    fn database_from_path_or_query() {
        for (uri, db) in [
            ("redis://h", 0),
            ("redis://h/3", 3),
            ("redis://h?db=4", 4),
            ("redis://h/3?db=5", 5),
        ] {
            assert_eq!(ok(uri).info.redis_settings().db(), db, "{uri}");
        }
        // Go splits the path on "/", so a bare trailing slash is an error.
        for uri in [
            "redis://h/",
            "redis://h/x",
            "redis://h/1/2",
            "redis://h?db=x",
        ] {
            assert!(parse(uri).is_err(), "{uri}");
        }
    }

    #[test]
    fn tls_schemes_and_skip_verify() {
        for scheme in ["rediss", "valkeys"] {
            assert_eq!(
                tls(&format!("{scheme}://user:pw@cache.example.com:6380")),
                ("cache.example.com".to_owned(), 6380, false)
            );
        }
        assert!(tls("rediss://h?skip_verify").2);
        assert!(tls("rediss://h?skip_verify=true").2);
        assert!(!tls("rediss://h?skip_verify=0").2);
        assert!(parse("rediss://h?skip_verify=yes").is_err());
        // Only TLS URIs read the parameter.
        assert_eq!(tcp("redis://h?skip_verify=yes").0, "h");
    }

    #[test]
    fn unix_sockets_timeouts_and_ignored_client_options() {
        let unix = ok("unix:///run/valkey.sock?db=2").info;
        assert!(
            matches!(unix.addr(), ConnectionAddr::Unix(path) if path.to_str() == Some("/run/valkey.sock"))
        );
        assert_eq!(unix.redis_settings().db(), 2);
        assert_eq!(
            ok("redis://h?dial_timeout=1m30s").connect_timeout,
            Some(Duration::from_secs(90))
        );
        assert_eq!(
            ok("redis://h?dial_timeout=1s&write_timeout=250ms").connect_timeout,
            Some(Duration::from_millis(250))
        );
        assert_eq!(ok("redis://h?dial_timeout=0s").connect_timeout, None);
        assert!(parse("redis://h?dial_timeout=1d").is_err());
        ok("redis://h?protocol=2&client_cache=0&max_retries=0&client_name=a&master_set=");
    }

    #[test]
    fn rejects_bad_uris_without_echoing_the_password() {
        for uri in [
            "",
            "localhost:6379",
            "http://:hunter2@h",
            "redis://:hunter2@h:70000",
            "redis://:hunter2@h/x",
            "redis://:hunter2@h?addr=other:6379",
            "redis://:hunter2@h?master_set=primary",
        ] {
            let error = parse(uri).err().unwrap_or_else(|| panic!("{uri} parsed"));
            assert!(error.starts_with("error parsing redis uri: "), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
    }
}
