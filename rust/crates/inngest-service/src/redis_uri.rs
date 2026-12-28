//! Go `connectToOrCreateRedisOption` (pkg/devserver/devserver.go): the
//! `--redis-uri` value, read as rueidis v1.0.68 `ParseURL` reads it.

use native_step_state::redis_connection::RedisConnectionTarget;
use percent_encoding::percent_decode_str;
use redis::{
    ConnectionAddr, ConnectionInfo, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo,
};
use std::{path::PathBuf, time::Duration};
use url::Url;

const DEFAULT_PORT: u16 = 6379;

pub(crate) struct RedisUri {
    pub target: RedisConnectionTarget,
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
    let query_values = |name: &str| {
        url.query_pairs()
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
            .collect::<Vec<_>>()
    };
    // Go uses nonempty master_set to select Sentinel; addr without it selects
    // Cluster. Sentinel resolves only the configured primary, while Cluster's
    // cross-slot schedule scripts remain unsupported.
    let master_set = query("master_set").filter(|set| !set.is_empty());
    let sentinel_addresses = query_values("addr");
    if master_set.is_none() && !sentinel_addresses.is_empty() {
        return Err(invalid("cluster (addr) is not supported"));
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
    let target = if let Some(master_set) = master_set {
        if unix {
            return Err(invalid("Sentinel is not supported with Unix sockets"));
        }
        // redis-rs configures Sentinel and discovered-master connections
        // separately. Go copies URL credentials to Sentinel only when a
        // username is present. TLS Sentinel transport is not available in this
        // URL contract, so fail closed rather than sending primary credentials
        // to Sentinel seeds over plaintext.
        if tls {
            return Err(invalid(
                "Sentinel with TLS requires separate Sentinel TLS settings",
            ));
        }
        let sentinel_settings = if let Some(username) = info.redis_settings().username() {
            let mut sentinel_settings = RedisConnectionInfo::default()
                .set_protocol(ProtocolVersion::RESP2)
                .set_skip_set_lib_name()
                .set_username(username.to_owned());
            if let Some(password) = info.redis_settings().password() {
                sentinel_settings = sentinel_settings.set_password(password.to_owned());
            }
            sentinel_settings
        } else {
            RedisConnectionInfo::default()
                .set_protocol(ProtocolVersion::RESP2)
                .set_skip_set_lib_name()
        };
        let mut sentinels = Vec::with_capacity(sentinel_addresses.len() + 1);
        sentinels.push(info.clone().set_redis_settings(sentinel_settings.clone()));
        for address in sentinel_addresses {
            sentinels.push(parse_sentinel_address(&address, sentinel_settings.clone())?);
        }
        RedisConnectionTarget::Sentinel {
            sentinels,
            master_set,
            primary: info.redis_settings().clone(),
            primary_tls: None,
        }
    } else {
        RedisConnectionTarget::Standalone(info)
    };
    Ok(RedisUri {
        target,
        connect_timeout,
    })
}

fn parse_sentinel_address(
    address: &str,
    settings: RedisConnectionInfo,
) -> Result<ConnectionInfo, String> {
    let address_url = Url::parse(&format!("redis://{address}"))
        .map_err(|_| invalid("invalid Sentinel address"))?;
    if !address_url.username().is_empty()
        || address_url.password().is_some()
        || !matches!(address_url.path(), "" | "/")
        || address_url.query().is_some()
        || address_url.fragment().is_some()
    {
        return Err(invalid("invalid Sentinel address"));
    }
    let host = match address_url.host() {
        Some(url::Host::Ipv6(address)) => address.to_string(),
        Some(host) => host.to_string(),
        None => return Err(invalid("invalid Sentinel address")),
    };
    ConnectionAddr::Tcp(host, address_url.port().unwrap_or(DEFAULT_PORT))
        .into_connection_info()
        .map(|info| info.set_redis_settings(settings))
        .map_err(|_| invalid("invalid Sentinel address"))
}

#[cfg(test)]
mod tests {
    use super::{RedisUri, parse};
    use native_step_state::redis_connection::RedisConnectionTarget;
    use redis::{ConnectionAddr, ConnectionInfo};
    use std::time::Duration;

    fn ok(uri: &str) -> RedisUri {
        parse(uri).unwrap_or_else(|error| panic!("{uri}: {error}"))
    }

    fn info(uri: &str) -> ConnectionInfo {
        match ok(uri).target {
            RedisConnectionTarget::Standalone(info) => info,
            RedisConnectionTarget::Sentinel { .. } => panic!("{uri}: expected standalone target"),
        }
    }

    fn tcp(uri: &str) -> (String, u16) {
        match info(uri).addr() {
            ConnectionAddr::Tcp(host, port) => (host.clone(), *port),
            other => panic!("{uri}: {other:?}"),
        }
    }

    fn tls(uri: &str) -> (String, u16, bool) {
        match info(uri).addr() {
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
        let parsed_info = info("redis://app%40team:p%3Aa%2Fss%40@cache.internal");
        assert_eq!(parsed_info.redis_settings().username(), Some("app@team"));
        assert_eq!(parsed_info.redis_settings().password(), Some("p:a/ss@"));
        let parsed_info = info("redis://:secret@cache.internal");
        assert_eq!(parsed_info.redis_settings().username(), None);
        assert_eq!(parsed_info.redis_settings().password(), Some("secret"));
        let parsed_info = info("redis://cache.internal");
        assert_eq!(parsed_info.redis_settings().password(), None);
    }

    #[test]
    fn database_from_path_or_query() {
        for (uri, db) in [
            ("redis://h", 0),
            ("redis://h/3", 3),
            ("redis://h?db=4", 4),
            ("redis://h/3?db=5", 5),
        ] {
            assert_eq!(info(uri).redis_settings().db(), db, "{uri}");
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
        let unix = info("unix:///run/valkey.sock?db=2");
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
        ] {
            let error = parse(uri).err().unwrap_or_else(|| panic!("{uri} parsed"));
            assert!(error.starts_with("error parsing redis uri: "), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn sentinel_uri_separates_primary_and_seed_settings() {
        let uri = ok(
            "redis://worker:secret@primary.internal:6380/3?master_set=cache&addr=sentinel-a:26379&addr=[2001:db8::2]:26380",
        );
        let RedisConnectionTarget::Sentinel {
            sentinels,
            master_set,
            primary,
            primary_tls,
        } = uri.target
        else {
            panic!("expected Sentinel target");
        };
        assert_eq!(master_set, "cache");
        assert_eq!(primary.db(), 3);
        assert_eq!(primary.username(), Some("worker"));
        assert_eq!(primary.password(), Some("secret"));
        assert_eq!(primary_tls, None);
        assert_eq!(sentinels.len(), 3);
        for (index, (host, port)) in [
            ("primary.internal", 6380),
            ("sentinel-a", 26379),
            ("2001:db8::2", 26380),
        ]
        .into_iter()
        .enumerate()
        {
            assert!(matches!(
                sentinels[index].addr(),
                ConnectionAddr::Tcp(actual_host, actual_port)
                    if actual_host == host && *actual_port == port
            ));
            assert_eq!(sentinels[index].redis_settings().db(), 0);
            assert_eq!(sentinels[index].redis_settings().username(), Some("worker"));
            assert_eq!(sentinels[index].redis_settings().password(), Some("secret"));
        }
    }

    #[test]
    fn sentinel_password_only_uri_does_not_send_primary_password_to_seeds() {
        let uri = ok("redis://:primary-secret@primary.internal?master_set=cache");
        let RedisConnectionTarget::Sentinel {
            sentinels, primary, ..
        } = uri.target
        else {
            panic!("expected Sentinel target");
        };
        assert_eq!(primary.password(), Some("primary-secret"));
        assert!(sentinels[0].redis_settings().password().is_none());
    }

    #[test]
    fn sentinel_tls_fails_closed_and_empty_master_set_stays_standalone() {
        let error = parse("rediss://user:secret@primary.internal?master_set=cache")
            .err()
            .unwrap();
        assert!(error.contains("Sentinel with TLS"));
        assert!(!error.contains("secret"));
        assert!(matches!(
            ok("rediss://primary.internal?master_set=").target,
            RedisConnectionTarget::Standalone(_)
        ));
        assert!(parse("redis://primary.internal?addr=sentinel:26379").is_err());
    }
}
