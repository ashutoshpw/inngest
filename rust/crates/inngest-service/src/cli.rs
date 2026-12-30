//! `inngest dev` and `inngest start` command-line integration.

use crate::{Config, PollOptions, ServerKind, settings};
use clap::{ArgAction, CommandFactory, Parser, Subcommand};
use std::{
    ffi::OsString,
    net::{SocketAddr, TcpListener, ToSocketAddrs},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const VERSION: &str = concat!(
    env!("INNGEST_BUILD_VERSION"),
    "-",
    env!("INNGEST_BUILD_HASH")
);
const DEFAULT_HOST: &str = "0.0.0.0";
const DEFAULT_PORT: i64 = 8288;
const DEFAULT_POLL_INTERVAL: i64 = 5;
const DEFAULT_TICK_MILLIS: i64 = 150;
const DEFAULT_RETRY_INTERVAL_SECONDS: i64 = 0;
const DEFAULT_POSTGRES_MAX_IDLE_CONNS: i64 = 10;
const DEFAULT_POSTGRES_MAX_OPEN_CONNS: i64 = 100;

#[derive(Debug, Parser)]
#[command(
    name = "inngest",
    version = VERSION,
    about = "The durable execution engine with built-in flow control."
)]
struct Cli {
    #[arg(long, global = true, action = ArgAction::SetTrue, help = "Output logs as JSON")]
    json: bool,
    #[arg(long, global = true, action = ArgAction::SetTrue, help = "Enable verbose logging")]
    verbose: bool,
    #[arg(
        short = 'l',
        long,
        global = true,
        default_value = "info",
        help = "Set the log level: trace, debug, info, warn, or error"
    )]
    log_level: String,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the Inngest Dev Server for local development.
    Dev(DevArgs),
    /// Run the Inngest server with external persistence.
    Start(StartArgs),
    /// Show the Inngest CLI version.
    Version,
    /// Inspect persisted SQLite worker ownership without changing it.
    Store(StoreArgs),
}

#[derive(Debug, clap::Args)]
struct StoreArgs {
    #[command(subcommand)]
    command: StoreCommand,
}

#[derive(Debug, Subcommand)]
enum StoreCommand {
    /// Report worker mode, active leases, and blockers for an existing store.
    Mode(StoreModeArgs),
    /// Review or explicitly transition an existing store from legacy to direct.
    Transition(StoreTransitionArgs),
}

#[derive(Debug, clap::Args)]
struct StoreModeArgs {
    /// Existing SQLite database file to inspect. This command never creates it.
    #[arg(long, required = true)]
    sqlite_path: PathBuf,
}

#[derive(Debug, clap::Args)]
struct StoreTransitionArgs {
    /// Existing SQLite database file to transition. This command never creates it.
    #[arg(long, required = true)]
    sqlite_path: PathBuf,
    /// New backup file path. Required with --apply and never overwritten.
    #[arg(long)]
    backup_path: Option<PathBuf>,
    /// Apply the durable direct marker after rechecking blockers and verifying the backup.
    #[arg(long)]
    apply: bool,
    /// Assert all Go/Rust legacy workers are stopped and external legacy Valkey work is drained.
    #[arg(long)]
    confirm_legacy_drained: bool,
}

#[derive(Debug, clap::Args)]
struct DevArgs {
    /// Force the isolated native worker for this dev server instance.
    #[arg(
        long,
        conflicts_with = "legacy_worker",
        help = "Start the native worker; existing unmarked data requires `store transition`"
    )]
    direct_worker: bool,
    /// Force the legacy dispatcher for this dev server instance.
    #[arg(
        long,
        conflicts_with = "direct_worker",
        help = "Force the legacy dispatcher"
    )]
    legacy_worker: bool,
    #[arg(short = 'u', long = "sdk-url", value_delimiter = ',', action = ArgAction::Append)]
    sdk_url: Option<Vec<String>>,
    #[arg(long, action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    no_discovery: Option<bool>,
    #[arg(long, action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    no_poll: Option<bool>,
    #[arg(long, action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    no_ui: Option<bool>,
    #[arg(long)]
    config: Option<String>,
    #[arg(long)]
    host: Option<String>,
    #[arg(short = 'p', long)]
    port: Option<i64>,
    #[arg(long, action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    persist: Option<bool>,
    #[arg(long)]
    poll_interval: Option<i64>,
    #[arg(long)]
    retry_interval: Option<i64>,
    #[arg(long)]
    queue_workers: Option<i64>,
    #[arg(long)]
    tick: Option<i64>,
    #[arg(long)]
    sqlite_dir: Option<String>,
    #[arg(long)]
    redis_uri: Option<String>,
    #[arg(long)]
    postgres_uri: Option<String>,
    #[arg(long)]
    postgres_max_idle_conns: Option<i64>,
    #[arg(long)]
    postgres_max_open_conns: Option<i64>,
    #[arg(long)]
    postgres_conn_max_idle_time: Option<i64>,
    #[arg(long)]
    postgres_conn_max_lifetime: Option<i64>,
}

#[derive(Debug, clap::Args)]
struct StartArgs {
    /// Force the isolated native worker for this server instance.
    #[arg(
        long,
        conflicts_with = "legacy_worker",
        help = "Start the native worker; existing unmarked data requires `store transition`"
    )]
    direct_worker: bool,
    /// Force the legacy dispatcher for this server instance.
    #[arg(
        long,
        conflicts_with = "direct_worker",
        help = "Force the legacy dispatcher"
    )]
    legacy_worker: bool,
    #[arg(long)]
    config: Option<String>,
    #[arg(long)]
    host: Option<String>,
    #[arg(short = 'p', long)]
    port: Option<i64>,
    #[arg(short = 'u', long = "sdk-url", value_delimiter = ',', action = ArgAction::Append)]
    sdk_url: Option<Vec<String>>,
    #[arg(long)]
    signing_key: Option<String>,
    #[arg(long = "event-key", value_delimiter = ',', action = ArgAction::Append)]
    event_key: Option<Vec<String>>,
    #[arg(long, action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    no_ui: Option<bool>,
    #[arg(long)]
    sqlite_dir: Option<String>,
    #[arg(long)]
    redis_uri: Option<String>,
    #[arg(long)]
    postgres_uri: Option<String>,
    #[arg(long)]
    postgres_max_idle_conns: Option<i64>,
    #[arg(long)]
    postgres_max_open_conns: Option<i64>,
    #[arg(long)]
    postgres_conn_max_idle_time: Option<i64>,
    #[arg(long)]
    postgres_conn_max_lifetime: Option<i64>,
    #[arg(long)]
    poll_interval: Option<i64>,
    #[arg(long)]
    retry_interval: Option<i64>,
    #[arg(long)]
    queue_workers: Option<i64>,
    #[arg(long)]
    tick: Option<i64>,
}

/// A validated server invocation, ready to enter the Tokio runtime.
pub struct CliInvocation {
    pub config: Config,
    pub polling: PollOptions,
    pub queue_workers: usize,
    pub tick_millis: u64,
    pub retry_interval_seconds: u64,
    pub cleanup_sqlite: Option<PathBuf>,
    pub direct_worker: bool,
    /// Explicitly retain the legacy worker when future auto selection is enabled.
    pub legacy_worker: bool,
    pub no_ui: bool,
}

pub enum CliAction {
    Server(Box<CliInvocation>),
    InspectStoreMode {
        path: PathBuf,
        json: bool,
    },
    TransitionStore {
        path: PathBuf,
        backup_path: Option<PathBuf>,
        apply: bool,
        confirm_legacy_drained: bool,
        json: bool,
    },
}

/// Parse the CLI and resolve config, environment, and flags before a runtime is built.
pub fn parse() -> Result<Option<CliAction>, String> {
    let cli = Cli::parse();
    // R095 owns configuring log handlers; these global flags are parsed here
    // so they remain valid before or after a subcommand.
    let _ = (&cli.json, &cli.verbose, &cli.log_level);
    let Some(command) = cli.command else {
        let mut command = Cli::command();
        command
            .print_help()
            .map_err(|error| format!("could not print help: {error}"))?;
        println!();
        return Ok(None);
    };

    match command {
        Command::Version => {
            println!("{VERSION}");
            Ok(None)
        }
        Command::Store(args) => match args.command {
            StoreCommand::Mode(args) => Ok(Some(CliAction::InspectStoreMode {
                path: args.sqlite_path,
                json: cli.json,
            })),
            StoreCommand::Transition(args) => {
                validate_store_transition_args(&args)?;
                Ok(Some(CliAction::TransitionStore {
                    path: args.sqlite_path,
                    backup_path: args.backup_path,
                    apply: args.apply,
                    confirm_legacy_drained: args.confirm_legacy_drained,
                    json: cli.json,
                }))
            }
        },
        Command::Dev(args) => prepare_dev(args)
            .map(|invocation| invocation.map(|invocation| CliAction::Server(Box::new(invocation)))),
        Command::Start(args) => prepare_start(args)
            .map(|invocation| invocation.map(|invocation| CliAction::Server(Box::new(invocation)))),
    }
}

fn validate_store_transition_args(args: &StoreTransitionArgs) -> Result<(), String> {
    if args.apply && args.backup_path.is_none() {
        return Err("Error: store transition --apply requires --backup-path".to_owned());
    }
    if args.apply && !args.confirm_legacy_drained {
        return Err("Error: store transition --apply requires --confirm-legacy-drained".to_owned());
    }
    Ok(())
}

fn prepare_dev(args: DevArgs) -> Result<Option<CliInvocation>, String> {
    let settings = load_settings(args.config.as_deref(), settings::Command::Dev)?;
    prepare_server(
        &settings,
        ServerKind::Dev,
        ServerArgs {
            direct_worker: args.direct_worker,
            legacy_worker: args.legacy_worker,
            host: args.host,
            port: args.port,
            sdk_url: args.sdk_url,
            sqlite_dir: args.sqlite_dir,
            redis_uri: args.redis_uri,
            queue_workers: args.queue_workers,
            poll_interval: args.poll_interval,
            retry_interval: args.retry_interval,
            tick: args.tick,
            postgres_uri: args.postgres_uri,
            postgres_max_idle_conns: args.postgres_max_idle_conns,
            postgres_max_open_conns: args.postgres_max_open_conns,
            postgres_conn_max_idle_time: args.postgres_conn_max_idle_time,
            postgres_conn_max_lifetime: args.postgres_conn_max_lifetime,
            signing_key: None,
            event_key: None,
            no_discovery: args.no_discovery,
            no_poll: args.no_poll,
            no_ui: args.no_ui,
            persist: args.persist,
        },
    )
}

fn prepare_start(args: StartArgs) -> Result<Option<CliInvocation>, String> {
    let settings = load_settings(args.config.as_deref(), settings::Command::Start)?;
    prepare_server(
        &settings,
        ServerKind::Cloud,
        ServerArgs {
            direct_worker: args.direct_worker,
            legacy_worker: args.legacy_worker,
            host: args.host,
            port: args.port,
            sdk_url: args.sdk_url,
            sqlite_dir: args.sqlite_dir,
            redis_uri: args.redis_uri,
            queue_workers: args.queue_workers,
            poll_interval: args.poll_interval,
            retry_interval: args.retry_interval,
            tick: args.tick,
            postgres_uri: args.postgres_uri,
            postgres_max_idle_conns: args.postgres_max_idle_conns,
            postgres_max_open_conns: args.postgres_max_open_conns,
            postgres_conn_max_idle_time: args.postgres_conn_max_idle_time,
            postgres_conn_max_lifetime: args.postgres_conn_max_lifetime,
            signing_key: args.signing_key,
            event_key: args.event_key,
            no_ui: args.no_ui,
            no_discovery: None,
            no_poll: None,
            persist: None,
        },
    )
}

struct ServerArgs {
    direct_worker: bool,
    legacy_worker: bool,
    host: Option<String>,
    port: Option<i64>,
    sdk_url: Option<Vec<String>>,
    sqlite_dir: Option<String>,
    redis_uri: Option<String>,
    queue_workers: Option<i64>,
    poll_interval: Option<i64>,
    retry_interval: Option<i64>,
    tick: Option<i64>,
    postgres_uri: Option<String>,
    postgres_max_idle_conns: Option<i64>,
    postgres_max_open_conns: Option<i64>,
    postgres_conn_max_idle_time: Option<i64>,
    postgres_conn_max_lifetime: Option<i64>,
    signing_key: Option<String>,
    event_key: Option<Vec<String>>,
    no_ui: Option<bool>,
    no_discovery: Option<bool>,
    no_poll: Option<bool>,
    persist: Option<bool>,
}

fn prepare_server(
    settings: &settings::Settings,
    kind: ServerKind,
    args: ServerArgs,
) -> Result<Option<CliInvocation>, String> {
    if args.direct_worker && args.legacy_worker {
        return Err("--direct-worker and --legacy-worker cannot be used together".to_owned());
    }
    let signing_key = settings.get_string("signing-key", args.signing_key.as_deref(), "");
    let event_keys = settings.get_string_list("event-key", args.event_key.as_deref());
    let no_ui = settings.get_bool("no-ui", args.no_ui, false);

    if kind == ServerKind::Cloud {
        validate_start_keys(&signing_key, &event_keys)?;
        validate_postgres_bounds(settings, &args)?;
    }

    let postgres_uri = settings.get_string("postgres-uri", args.postgres_uri.as_deref(), "");
    if !postgres_uri.is_empty() {
        return Err("--postgres-uri requires PostgreSQL support (R098)".to_owned());
    }
    if let Some(flag) = unsupported_postgres_setting(settings, &args) {
        return Err(format!("--{flag} requires PostgreSQL support (R098)"));
    }
    if let Some(flag) = unsupported_setting(settings) {
        return Err(format!(
            "--{flag} is not implemented by the Rust service yet"
        ));
    }

    let host_is_set = settings.is_set("host") || args.host.is_some();
    let port_is_set = settings.is_set("port") || args.port.is_some();
    let existing_listen_addr = settings.get_string("listen-addr", None, "");
    let listen_addr = if !host_is_set && !port_is_set && !existing_listen_addr.is_empty() {
        existing_listen_addr
    } else {
        let host = settings.get_string("host", args.host.as_deref(), DEFAULT_HOST);
        let host = if host.is_empty() {
            DEFAULT_HOST.to_owned()
        } else {
            host
        };
        let port = settings.get_int("port", args.port, DEFAULT_PORT);
        if !(0..=i64::from(u16::MAX)).contains(&port) {
            return Err("port must be an integer from 0 to 65535".to_owned());
        }
        resolve_host_port(&host, port as u16)?
    };
    let mut listen_addr = listen_addr
        .parse::<SocketAddr>()
        .map_err(|_| "host and port must resolve to an IP:port address".to_owned())?;
    if kind == ServerKind::Dev {
        let resolved = resolve_dev_port(listen_addr)?;
        if resolved.port() != listen_addr.port() {
            eprintln!(
                "warning: port {} is in use; using {} for the dev server",
                listen_addr.port(),
                resolved.port()
            );
        }
        listen_addr = resolved;
    }

    let urls = settings.get_string_list("sdk-url", args.sdk_url.as_deref());
    let no_discovery = settings.get_bool("no-discovery", args.no_discovery, false);
    let no_poll = settings.get_bool("no-poll", args.no_poll, false);
    let poll_interval =
        settings.get_int("poll-interval", args.poll_interval, DEFAULT_POLL_INTERVAL);
    let polling = PollOptions::from_resolved(kind, urls, no_discovery, no_poll, poll_interval)?;

    let queue_workers = settings.get_int(
        "queue-workers",
        args.queue_workers,
        crate::DEFAULT_QUEUE_WORKERS as i64,
    );
    let queue_workers = queue_workers.to_string();
    let queue_workers = crate::config::queue_workers_from_value(Some(&queue_workers))?;

    let tick_millis = settings.get_int("tick", args.tick, DEFAULT_TICK_MILLIS);
    let tick_millis = if tick_millis == 0 {
        DEFAULT_TICK_MILLIS
    } else {
        tick_millis
    };
    let tick_millis = u64::try_from(tick_millis)
        .map_err(|_| "tick must be a non-negative number of milliseconds".to_owned())?;
    let retry_interval_seconds = settings.get_int(
        "retry-interval",
        args.retry_interval,
        DEFAULT_RETRY_INTERVAL_SECONDS,
    );
    let retry_interval_seconds = u64::try_from(retry_interval_seconds)
        .map_err(|_| "retry-interval must be a non-negative number of seconds".to_owned())?;

    let redis_uri = settings.get_string("redis-uri", args.redis_uri.as_deref(), "");
    let valkey_password = settings.get_string("valkey-password", None, "");
    if redis_uri.is_empty() && valkey_password.is_empty() {
        return Err(
            "the Rust service requires external Valkey; provide --redis-uri or INGEST_REDIS_URI"
                .to_owned(),
        );
    }

    let persisted = match kind {
        ServerKind::Dev => settings.get_bool("persist", args.persist, false),
        ServerKind::Cloud => true,
    };
    let direct_sqlite_path = settings.get_string("sqlite-path", None, "");
    let (sqlite_path, cleanup_sqlite) = if kind == ServerKind::Dev && !persisted {
        if !direct_sqlite_path.is_empty() {
            (PathBuf::from(direct_sqlite_path), None)
        } else {
            let path = temporary_sqlite_path()?;
            (path.clone(), Some(path))
        }
    } else if !direct_sqlite_path.is_empty()
        && !settings.is_set("sqlite-dir")
        && args.sqlite_dir.is_none()
    {
        (PathBuf::from(direct_sqlite_path), None)
    } else {
        let directory = settings.get_string("sqlite-dir", args.sqlite_dir.as_deref(), ".inngest");
        let directory = if directory.is_empty() {
            ".inngest".to_owned()
        } else {
            directory
        };
        (PathBuf::from(directory).join("main.db"), None)
    };

    let mut config_pairs = vec![
        ("INGEST_LISTEN_ADDR", listen_addr.to_string()),
        ("INGEST_SQLITE_PATH", sqlite_path.display().to_string()),
        ("INGEST_SERVER_KIND", kind.as_str().to_owned()),
    ];
    if !signing_key.is_empty() {
        config_pairs.push(("INGEST_SIGNING_KEY", signing_key));
    }
    if !redis_uri.is_empty() {
        config_pairs.push(("INGEST_REDIS_URI", redis_uri));
    } else {
        let valkey_host = settings.get_string("valkey-host", None, "127.0.0.1");
        let valkey_port = settings.get_int("valkey-port", None, 6379);
        let valkey_username = settings.get_string("valkey-username", None, "");
        let valkey_connect_timeout = settings.get_int("valkey-connect-timeout-ms", None, 2_000);
        let valkey_command_timeout = settings.get_int("valkey-command-timeout-ms", None, 1_000);
        config_pairs.extend([
            ("INGEST_VALKEY_HOST", valkey_host),
            ("INGEST_VALKEY_PORT", valkey_port.to_string()),
            ("INGEST_VALKEY_PASSWORD", valkey_password),
            (
                "INGEST_VALKEY_CONNECT_TIMEOUT_MS",
                valkey_connect_timeout.to_string(),
            ),
            (
                "INGEST_VALKEY_COMMAND_TIMEOUT_MS",
                valkey_command_timeout.to_string(),
            ),
        ]);
        if !valkey_username.is_empty() {
            config_pairs.push(("INGEST_VALKEY_USERNAME", valkey_username));
        }
    }

    let mut config = Config::from_pairs(config_pairs)?;
    // Keep typed list entries intact instead of flattening them through the
    // legacy comma-separated INGEST_EVENT_KEYS parser.
    config.event_keys = event_keys;
    Ok(Some(CliInvocation {
        config,
        polling,
        queue_workers,
        tick_millis,
        retry_interval_seconds,
        cleanup_sqlite,
        direct_worker: args.direct_worker,
        legacy_worker: args.legacy_worker,
        no_ui,
    }))
}

fn load_settings(
    explicit_path: Option<&str>,
    command: settings::Command,
) -> Result<settings::Settings, String> {
    let env = utf8_environment()?;
    let cwd = std::env::current_dir()
        .map_err(|error| format!("could not get current directory: {error}"))?;
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    let explicit_path = explicit_path.map(Path::new);
    let settings = settings::Settings::load(settings::LoadInput {
        explicit_path,
        cwd: &cwd,
        home: home.as_deref(),
        env: &env,
        command,
    })?;
    for warning in settings.warnings() {
        eprintln!("warning: {warning}");
    }
    Ok(settings)
}

fn utf8_environment() -> Result<Vec<(String, String)>, String> {
    let mut values = Vec::new();
    for (name, value) in std::env::vars_os() {
        let name_lossy = name.to_string_lossy().into_owned();
        let name = match name.into_string() {
            Ok(name) => name,
            Err(_) if name_lossy.starts_with("INGEST_") || name_lossy.starts_with("INNGEST_") => {
                return Err("Inngest environment variable names must contain UTF-8 text".to_owned());
            }
            Err(_) => continue,
        };
        let value = match value.into_string() {
            Ok(value) => value,
            Err(_) if name.starts_with("INGEST_") || name.starts_with("INNGEST_") => {
                return Err(format!("{name} must contain UTF-8 text"));
            }
            Err(_) => continue,
        };
        values.push((name, value));
    }
    Ok(values)
}

fn validate_start_keys(signing_key: &str, event_keys: &[String]) -> Result<(), String> {
    if signing_key.is_empty() {
        return Err("Error: signing-key is required".to_owned());
    }
    if !signing_key.len().is_multiple_of(2) {
        return Err("Error: signing-key must be hex string with even number of chars".to_owned());
    }
    if !signing_key.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("Error: signing-key must be valid hex string".to_owned());
    }
    if event_keys.is_empty() {
        return Err("Error: at least one event-key is required".to_owned());
    }
    Ok(())
}

fn validate_postgres_bounds(
    settings: &settings::Settings,
    args: &ServerArgs,
) -> Result<(), String> {
    let max_idle = settings.get_int(
        "postgres-max-idle-conns",
        args.postgres_max_idle_conns,
        DEFAULT_POSTGRES_MAX_IDLE_CONNS,
    );
    let max_open = settings.get_int(
        "postgres-max-open-conns",
        args.postgres_max_open_conns,
        DEFAULT_POSTGRES_MAX_OPEN_CONNS,
    );
    if max_open <= 1 {
        return Err(format!(
            "Error: postgres-max-open-conns ({max_open}) must be greater than 1"
        ));
    }
    if max_idle > max_open {
        return Err(format!(
            "Error: postgres-max-idle-conns ({max_idle}) cannot be greater than postgres-max-open-conns ({max_open})"
        ));
    }
    Ok(())
}

fn unsupported_setting(settings: &settings::Settings) -> Option<&'static str> {
    [
        "connect-gateway-port",
        "connect-gateway-grpc-port",
        "connect-gateway-grpc-ip",
        "connect-executor-grpc-port",
        "connect-executor-grpc-ip",
        "debug-api-port",
        "system-trace-endpoint",
        "system-trace-url-path",
    ]
    .into_iter()
    .find(|key| settings.is_set(key))
}

fn unsupported_postgres_setting(
    settings: &settings::Settings,
    args: &ServerArgs,
) -> Option<&'static str> {
    [
        (
            "postgres-max-idle-conns",
            args.postgres_max_idle_conns.is_some(),
        ),
        (
            "postgres-max-open-conns",
            args.postgres_max_open_conns.is_some(),
        ),
        (
            "postgres-conn-max-idle-time",
            args.postgres_conn_max_idle_time.is_some(),
        ),
        (
            "postgres-conn-max-lifetime",
            args.postgres_conn_max_lifetime.is_some(),
        ),
    ]
    .into_iter()
    .find_map(|(key, cli_set)| (cli_set || settings.is_set(key)).then_some(key))
}

fn resolve_host_port(host: &str, port: u16) -> Result<String, String> {
    let authority = if host.starts_with('[') && host.ends_with(']') {
        format!("{host}:{port}")
    } else if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let address = authority
        .to_socket_addrs()
        .map_err(|_| "host and port must resolve to an IP:port address".to_owned())?
        .next()
        .ok_or_else(|| "host and port must resolve to an IP:port address".to_owned())?;
    Ok(address.to_string())
}

fn resolve_dev_port(address: SocketAddr) -> Result<SocketAddr, String> {
    if address.port() == 0 {
        return Ok(address);
    }
    for port in address.port()..=u16::MAX {
        let candidate = SocketAddr::new(address.ip(), port);
        if let Ok(listener) = TcpListener::bind(candidate) {
            drop(listener);
            return Ok(candidate);
        }
    }
    Err("could not find an open port for the dev server API".to_owned())
}

fn temporary_sqlite_path() -> Result<PathBuf, String> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_owned())?
        .as_nanos();
    Ok(std::env::temp_dir().join(format!("inngest-dev-{}-{nanos}.sqlite", std::process::id())))
}

/// Remove the temporary SQLite database created for a non-persistent dev run.
pub fn cleanup(invocation: &CliInvocation) -> Result<(), String> {
    let Some(path) = &invocation.cleanup_sqlite else {
        return Ok(());
    };
    for suffix in ["", "-wal", "-shm"] {
        let mut candidate = OsString::from(path.as_os_str());
        candidate.push(suffix);
        match std::fs::remove_file(candidate) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err("could not remove temporary SQLite database".to_owned()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Cli, Command, ServerArgs, StoreCommand, prepare_server};
    use crate::{
        ServerKind,
        settings::{Command as SettingsCommand, LoadInput, Settings},
    };
    use clap::Parser;
    use std::{net::TcpListener, path::PathBuf};
    use tempfile::TempDir;

    #[test]
    fn global_flags_parse_before_and_after_subcommands() {
        let before = Cli::try_parse_from([
            "inngest",
            "--json",
            "--log-level",
            "debug",
            "dev",
            "--verbose",
        ])
        .unwrap();
        assert!(before.json && before.verbose);
        assert_eq!(before.log_level, "debug");
        assert!(matches!(before.command, Some(Command::Dev(_))));

        let after =
            Cli::try_parse_from(["inngest", "start", "--json", "-l", "warn", "--verbose"]).unwrap();
        assert!(after.json && after.verbose);
        assert_eq!(after.log_level, "warn");
        assert!(matches!(after.command, Some(Command::Start(_))));
    }

    #[test]
    fn store_mode_requires_an_explicit_existing_sqlite_path() {
        let cli = Cli::try_parse_from([
            "inngest",
            "--json",
            "store",
            "mode",
            "--sqlite-path",
            "/var/lib/inngest/main.db",
        ])
        .unwrap();
        let json = cli.json;
        let Some(Command::Store(args)) = cli.command else {
            panic!("expected store command");
        };
        let StoreCommand::Mode(args) = args.command else {
            panic!("expected store mode command");
        };
        assert_eq!(args.sqlite_path, PathBuf::from("/var/lib/inngest/main.db"));
        assert!(json);

        assert!(Cli::try_parse_from(["inngest", "store", "mode"]).is_err());
    }

    #[test]
    fn store_transition_is_dry_run_unless_apply_and_confirmation_are_explicit() {
        use super::validate_store_transition_args;
        let cli = Cli::try_parse_from([
            "inngest",
            "store",
            "transition",
            "--sqlite-path",
            "/var/lib/inngest/main.db",
            "--backup-path",
            "/var/lib/inngest/main.before-direct.db",
        ])
        .unwrap();
        let Some(Command::Store(args)) = cli.command else {
            panic!("expected store command");
        };
        let StoreCommand::Transition(args) = args.command else {
            panic!("expected store transition command");
        };
        assert_eq!(args.sqlite_path, PathBuf::from("/var/lib/inngest/main.db"));
        assert_eq!(
            args.backup_path,
            Some(PathBuf::from("/var/lib/inngest/main.before-direct.db"))
        );
        assert!(!args.apply);
        assert!(!args.confirm_legacy_drained);
        assert!(validate_store_transition_args(&args).is_ok());

        assert!(Cli::try_parse_from(["inngest", "store", "transition"]).is_err());
        let incomplete = Cli::try_parse_from([
            "inngest",
            "store",
            "transition",
            "--sqlite-path",
            "/var/lib/inngest/main.db",
            "--apply",
            "--backup-path",
            "/var/lib/inngest/main.before-direct.db",
        ])
        .unwrap();
        let Some(Command::Store(args)) = incomplete.command else {
            panic!("expected store command");
        };
        let StoreCommand::Transition(args) = args.command else {
            panic!("expected transition command");
        };
        assert!(
            validate_store_transition_args(&args)
                .unwrap_err()
                .contains("--confirm-legacy-drained")
        );
    }

    #[test]
    fn repeated_list_flags_split_commas_and_bools_accept_explicit_false() {
        let cli = Cli::try_parse_from([
            "inngest",
            "dev",
            "-u",
            "http://one,http://two",
            "--sdk-url",
            "http://three",
            "--no-discovery=false",
            "--no-poll",
            "--persist=false",
            "--no-ui",
        ])
        .unwrap();
        let Some(Command::Dev(args)) = cli.command else {
            panic!("expected dev command");
        };
        assert_eq!(
            args.sdk_url.unwrap(),
            ["http://one", "http://two", "http://three"]
        );
        assert_eq!(args.no_discovery, Some(false));
        assert_eq!(args.no_poll, Some(true));
        assert_eq!(args.persist, Some(false));
        assert_eq!(args.no_ui, Some(true));
    }

    #[test]
    fn dev_and_start_without_mode_flags_use_automatic_mode() {
        let cli = Cli::try_parse_from(["inngest", "dev"]).unwrap();
        let Some(Command::Dev(args)) = cli.command else {
            panic!("expected dev command");
        };
        assert!(!args.direct_worker);
        assert!(!args.legacy_worker);
        assert_eq!(args.queue_workers, None);

        let cli = Cli::try_parse_from(["inngest", "start"]).unwrap();
        let Some(Command::Start(args)) = cli.command else {
            panic!("expected start command");
        };
        assert!(!args.direct_worker);
        assert!(!args.legacy_worker);
        assert_eq!(args.queue_workers, None);
    }

    #[test]
    fn direct_and_legacy_worker_modes_are_explicit_and_mutually_exclusive() {
        let cli = Cli::try_parse_from(["inngest", "dev", "--direct-worker"]).unwrap();
        let Some(Command::Dev(args)) = cli.command else {
            panic!("expected dev command");
        };
        assert!(args.direct_worker);
        assert!(!args.legacy_worker);

        let cli = Cli::try_parse_from(["inngest", "dev", "--legacy-worker"]).unwrap();
        let Some(Command::Dev(args)) = cli.command else {
            panic!("expected dev command");
        };
        assert!(!args.direct_worker);
        assert!(args.legacy_worker);

        let cli = Cli::try_parse_from(["inngest", "start", "--direct-worker"]).unwrap();
        let Some(Command::Start(args)) = cli.command else {
            panic!("expected start command");
        };
        assert!(args.direct_worker);
        assert!(!args.legacy_worker);

        let cli = Cli::try_parse_from(["inngest", "start", "--legacy-worker"]).unwrap();
        let Some(Command::Start(args)) = cli.command else {
            panic!("expected start command");
        };
        assert!(!args.direct_worker);
        assert!(args.legacy_worker);
        assert!(
            Cli::try_parse_from(["inngest", "start", "--direct-worker", "--legacy-worker"])
                .is_err()
        );
    }

    #[test]
    fn direct_worker_help_points_existing_stores_to_offline_transition() {
        for command in ["dev", "start"] {
            let error = match Cli::try_parse_from(["inngest", command, "--help"]) {
                Ok(_) => panic!("--help unexpectedly returned a command"),
                Err(error) => error,
            };
            assert!(error.to_string().contains("store transition"));
        }
    }

    #[test]
    fn start_flags_keep_repeatable_event_keys_and_postgres_values() {
        let cli = Cli::try_parse_from([
            "inngest",
            "start",
            "--direct-worker",
            "--signing-key",
            "0123456789abcdef",
            "--event-key",
            "one,two",
            "--event-key",
            "three",
            "--no-ui",
            "--postgres-uri",
            "postgres://example/db",
            "--postgres-max-open-conns",
            "55",
        ])
        .unwrap();
        let Some(Command::Start(args)) = cli.command else {
            panic!("expected start command");
        };
        assert!(args.direct_worker);
        assert!(!args.legacy_worker);
        assert_eq!(args.signing_key.as_deref(), Some("0123456789abcdef"));
        assert_eq!(args.event_key.unwrap(), ["one", "two", "three"]);
        assert_eq!(args.postgres_uri.as_deref(), Some("postgres://example/db"));
        assert_eq!(args.postgres_max_open_conns, Some(55));
        assert_eq!(args.no_ui, Some(true));
    }

    #[test]
    fn resolved_cli_list_values_reach_config_and_polling_without_normalization() {
        let temp = TempDir::new().unwrap();
        let env = vec![(
            "INNGEST_REDIS_URI".to_owned(),
            "redis://127.0.0.1".to_owned(),
        )];
        let settings = Settings::load(LoadInput {
            explicit_path: None,
            cwd: temp.path(),
            home: None,
            env: &env,
            command: SettingsCommand::Start,
        })
        .unwrap();
        let invocation = prepare_server(
            &settings,
            ServerKind::Cloud,
            ServerArgs {
                direct_worker: false,
                legacy_worker: false,
                host: None,
                port: None,
                sdk_url: Some(vec![" http://one".to_owned(), "http://two ".to_owned()]),
                sqlite_dir: None,
                redis_uri: None,
                queue_workers: None,
                poll_interval: None,
                retry_interval: None,
                tick: None,
                postgres_uri: None,
                postgres_max_idle_conns: None,
                postgres_max_open_conns: None,
                postgres_conn_max_idle_time: None,
                postgres_conn_max_lifetime: None,
                signing_key: Some("0123456789abcdef".to_owned()),
                event_key: Some(vec![" event-key ".to_owned()]),
                no_ui: None,
                no_discovery: None,
                no_poll: None,
                persist: None,
            },
        )
        .unwrap()
        .unwrap();

        assert_eq!(invocation.config.event_keys, [" event-key "]);
        assert_eq!(invocation.polling.urls, [" http://one", "http://two "]);
        assert!(!invocation.direct_worker);
        assert!(!invocation.legacy_worker);
        assert_eq!(invocation.queue_workers, crate::DEFAULT_QUEUE_WORKERS);
    }

    #[test]
    fn dev_prepares_without_signing_or_event_keys_with_external_valkey() {
        let temp = TempDir::new().unwrap();
        let env = vec![(
            "INNGEST_REDIS_URI".to_owned(),
            "redis://127.0.0.1:6379".to_owned(),
        )];
        let settings = Settings::load(LoadInput {
            explicit_path: None,
            cwd: temp.path(),
            home: None,
            env: &env,
            command: SettingsCommand::Dev,
        })
        .unwrap();
        let invocation = prepare_server(
            &settings,
            ServerKind::Dev,
            ServerArgs {
                direct_worker: true,
                legacy_worker: false,
                host: None,
                port: None,
                sdk_url: None,
                sqlite_dir: None,
                redis_uri: None,
                queue_workers: None,
                poll_interval: None,
                retry_interval: None,
                tick: None,
                postgres_uri: None,
                postgres_max_idle_conns: None,
                postgres_max_open_conns: None,
                postgres_conn_max_idle_time: None,
                postgres_conn_max_lifetime: None,
                signing_key: None,
                event_key: None,
                no_ui: Some(true),
                no_discovery: None,
                no_poll: None,
                persist: None,
            },
        )
        .unwrap()
        .unwrap();

        assert!(invocation.config.signing_key.is_empty());
        assert!(invocation.config.event_keys.is_empty());
        assert!(invocation.cleanup_sqlite.is_some());
        assert!(invocation.direct_worker);
        assert!(invocation.no_ui);
    }

    #[test]
    fn dev_port_conflict_uses_the_next_available_port() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let occupied = listener.local_addr().unwrap();
        if occupied.port() == u16::MAX {
            return;
        }
        let resolved = super::resolve_dev_port(occupied).unwrap();
        assert_eq!(resolved.ip(), occupied.ip());
        assert!(resolved.port() > occupied.port());
    }
}
