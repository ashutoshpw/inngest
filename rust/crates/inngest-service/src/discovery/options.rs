//! Settings of app polling and discovery: Go's `--sdk-url`, `--no-discovery`,
//! `--no-poll` and `--poll-interval`.
use std::time::Duration;

use crate::ServerKind;

/// Go `discovery.Ports`.
const PORTS: [u16; 27] = [
    80, 443, 3000, 3001, 3002, 3003, 3004, 3005, 3006, 3007, 3008, 3009, 3010, 4321, 5000, 5173,
    8000, 8080, 8081, 8888, 8910, 8911, 8912, 8913, 8914, 8915, 8787,
];
/// Go `DefaultPollInterval`.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollOptions {
    /// App serve URLs to sync at startup.
    pub urls: Vec<String>,
    /// Sync healthy apps again each interval, not only errored ones.
    pub poll: bool,
    pub interval: Duration,
    /// Scan local ports for SDKs until an app exists.
    pub autodiscover: bool,
    pub ports: Vec<u16>,
}

impl PollOptions {
    /// Resolve already parsed CLI/config values without splitting or trimming
    /// list entries. Go's `GetStringSlice` passes typed config arrays through
    /// unchanged; the environment-backed constructors below keep the existing
    /// Rust `INGEST_*` behavior.
    pub(crate) fn from_resolved(
        server_kind: ServerKind,
        urls: Vec<String>,
        no_discovery: bool,
        no_poll: bool,
        poll_interval_seconds: i64,
    ) -> Result<Self, String> {
        let seconds = u32::try_from(poll_interval_seconds)
            .map_err(|_| "INGEST_POLL_INTERVAL must be a number of seconds".to_owned())?;
        let dev = server_kind == ServerKind::Dev;
        let mut ports = PORTS.to_vec();
        ports.extend(
            std::env::var("PORT")
                .ok()
                .and_then(|port| port.parse::<u16>().ok()),
        );
        Ok(Self {
            urls,
            poll: dev && !no_poll,
            interval: match seconds {
                0 => DEFAULT_INTERVAL,
                seconds => Duration::from_secs(seconds.into()),
            },
            autodiscover: dev && !no_discovery,
            ports,
        })
    }

    pub fn from_env(server_kind: ServerKind) -> Result<Self, String> {
        Self::from_lookup(server_kind, |name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(format!("{name} must contain UTF-8 text"))
            }
        })
    }

    /// Go `inngest dev` polls and autodiscovers unless told not to; `inngest
    /// start` (the cloud kind) does neither and ignores those two settings.
    fn from_lookup(
        server_kind: ServerKind,
        value: impl Fn(&str) -> Result<Option<String>, String>,
    ) -> Result<Self, String> {
        let flag = |name: &str| match value(name)?.as_deref() {
            None | Some("" | "0" | "false") => Ok(false),
            Some("1" | "true") => Ok(true),
            Some(_) => Err(format!("{name} must be true or false")),
        };
        let dev = server_kind == ServerKind::Dev;
        let no_discovery = flag("INGEST_NO_DISCOVERY")?;
        let no_poll = flag("INGEST_NO_POLL")?;
        let seconds = match value("INGEST_POLL_INTERVAL")? {
            Some(value) => value
                .parse::<u32>()
                .map_err(|_| "INGEST_POLL_INTERVAL must be a number of seconds".to_owned())?,
            None => 0,
        };
        let mut ports = PORTS.to_vec();
        // Go also scans `$PORT`.
        ports.extend(
            value("PORT")
                .ok()
                .flatten()
                .and_then(|port| port.parse::<u16>().ok()),
        );
        Ok(Self {
            urls: value("INGEST_SDK_URLS")?
                .iter()
                .flat_map(|urls| urls.split(','))
                .map(str::trim)
                .filter(|url| !url.is_empty())
                .map(str::to_owned)
                .collect(),
            poll: dev && !no_poll,
            interval: match seconds {
                0 => DEFAULT_INTERVAL,
                seconds => Duration::from_secs(seconds.into()),
            },
            autodiscover: dev && !no_discovery,
            ports,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, time::Duration};

    use super::PollOptions;
    use crate::ServerKind;

    fn options(kind: ServerKind, values: &[(&str, &str)]) -> Result<PollOptions, String> {
        let values: HashMap<&str, &str> = values.iter().copied().collect();
        PollOptions::from_lookup(kind, |name| Ok(values.get(name).map(|v| (*v).to_owned())))
    }

    #[test]
    fn a_dev_server_polls_and_discovers_by_default() {
        let dev = options(ServerKind::Dev, &[]).unwrap();
        assert!(dev.poll && dev.autodiscover && dev.urls.is_empty());
        assert_eq!(dev.interval, Duration::from_secs(5));
        assert!(!dev.ports.contains(&8288));

        let cloud = options(ServerKind::Cloud, &[]).unwrap();
        assert!(!cloud.poll && !cloud.autodiscover);
    }

    #[test]
    fn settings_follow_the_go_flags() {
        let values = [
            ("INGEST_SDK_URLS", "localhost:3000/api/inngest, http://b,"),
            ("INGEST_NO_DISCOVERY", "true"),
            ("INGEST_NO_POLL", "1"),
            ("INGEST_POLL_INTERVAL", "2"),
            ("PORT", "9123"),
        ];
        let dev = options(ServerKind::Dev, &values).unwrap();
        assert_eq!(dev.urls, ["localhost:3000/api/inngest", "http://b"]);
        assert!(!dev.poll && !dev.autodiscover);
        assert_eq!(dev.interval, Duration::from_secs(2));
        assert_eq!(dev.ports.last(), Some(&9123));
        assert!(options(ServerKind::Dev, &[("INGEST_NO_POLL", "yes")]).is_err());
        assert!(options(ServerKind::Dev, &[("INGEST_POLL_INTERVAL", "-1")]).is_err());
    }
}
