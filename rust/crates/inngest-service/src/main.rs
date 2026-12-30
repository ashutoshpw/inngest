use inngest_service::{
    ServiceSession, ShutdownContext,
    cli::{self, CliAction, CliInvocation},
    connect_gateway::{DevConnectGateway, DevConnectGatewayOptions},
    debug_api::DebugApi,
    store_mode,
};
use sdk_transport::sdk_http::AddressPolicy;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    process::ExitCode,
    time::Instant,
};
use tokio::net::TcpListener;

fn main() -> ExitCode {
    // Rust 2024 marks process-environment mutation unsafe; this is before any
    // runtime or other threads exist, so the process-wide timezone is stable.
    unsafe { std::env::set_var("TZ", "UTC") };
    let action = match cli::parse() {
        Ok(Some(action)) => action,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            println!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let invocation = match action {
        CliAction::Server(invocation) => *invocation,
        CliAction::InspectStoreMode { path, json } => return inspect_store_mode(&path, json),
        CliAction::TransitionStore {
            path,
            backup_path,
            apply,
            confirm_legacy_drained,
            json,
        } => {
            return transition_store(
                &path,
                backup_path.as_deref(),
                apply,
                confirm_legacy_drained,
                json,
            );
        }
    };
    let context = ShutdownContext::new();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            context.begin_stop();
            eprintln!("inngest: could not build service runtime");
            return ExitCode::FAILURE;
        }
    };
    let mut session = if invocation.direct_worker {
        ServiceSession::new_direct(context.clone())
    } else if invocation.legacy_worker {
        ServiceSession::new_legacy(context.clone())
    } else {
        ServiceSession::new_auto(context.clone())
    };
    let primary = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(run(&mut session, context.clone(), &invocation))
    }))
    .unwrap_or_else(|_| {
        session.record_panic();
        Err("service work panicked; hidden server work unconfirmed".to_owned())
    });
    context.begin_stop();
    let mut cleanup_panicked = false;
    let cleanup = loop {
        match catch_unwind(AssertUnwindSafe(|| runtime.block_on(session.close()))) {
            Ok(result) => break result,
            Err(_) => {
                // Discard only invalid server work, retaining the actual pool,
                // session and runtime while driving remaining cleanup anew.
                session.record_panic();
                if !cleanup_panicked {
                    eprintln!(
                        "inngest-service: cleanup panicked; retaining resources for remaining cleanup; hidden work unconfirmed"
                    );
                }
                cleanup_panicked = true;
            }
        }
    };
    let cleanup = if cleanup_panicked {
        Err(format!(
            "resource cleanup panicked; hidden work unconfirmed; remaining cleanup: {}",
            cleanup.err().unwrap_or_else(|| "completed".to_owned())
        ))
    } else {
        cleanup
    };
    if let Err(error) = &primary {
        eprintln!("inngest: {error}");
    }
    if let Err(error) = &cleanup {
        eprintln!("inngest cleanup: {error}");
    }
    drop(session);
    // Runtime disposal can block on hidden work. Its eventual return is not a join receipt.
    drop(runtime);
    let database_cleanup = cli::cleanup(&invocation);
    if let Err(error) = &database_cleanup {
        eprintln!("inngest cleanup: {error}");
    }
    let late = context.until().is_some_and(|until| Instant::now() >= until);
    if late {
        eprintln!("inngest: ShutdownIncomplete: runtime retirement exceeded original deadline");
    }
    if primary.is_ok() && cleanup.is_ok() && database_cleanup.is_ok() && !late {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn inspect_store_mode(path: &std::path::Path, json: bool) -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            eprintln!("inngest: could not build runtime for read-only store inspection");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(store_mode::inspect_path(path)) {
        Ok(report) if json => match serde_json::to_string_pretty(&report) {
            Ok(output) => {
                println!("{output}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!("inngest: could not encode store inspection report");
                ExitCode::FAILURE
            }
        },
        Ok(report) => {
            print!("{}", store_mode::render_human(path, &report));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("inngest store mode: {error}");
            ExitCode::FAILURE
        }
    }
}

fn transition_store(
    path: &std::path::Path,
    backup_path: Option<&std::path::Path>,
    apply: bool,
    confirm_legacy_drained: bool,
    json: bool,
) -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            eprintln!("inngest: could not build runtime for store transition");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(store_mode::transition_path(
        path,
        backup_path,
        apply,
        confirm_legacy_drained,
    )) {
        Ok(report) if json => match serde_json::to_string_pretty(&report) {
            Ok(output) => {
                println!("{output}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!("inngest: could not encode store transition report");
                ExitCode::FAILURE
            }
        },
        Ok(report) => {
            print!("{}", store_mode::render_transition_human(&report));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("inngest store transition: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(
    session: &mut ServiceSession,
    context: ShutdownContext,
    invocation: &CliInvocation,
) -> Result<(), String> {
    validate_startup(invocation)?;
    let config = &invocation.config;
    let mut shutdown = Box::pin(shutdown_signal(context.clone())?);

    // Reserve every configured listener before SessionLease can persist the
    // direct-store identity. An occupied HTTP, Connect, or DEBUG port is an
    // invalid startup and must not leave the SQLite store in direct mode.
    let listener = tokio::select! {
        biased;
        result = &mut shutdown => { result?; return Ok(()); }
        result = TcpListener::bind(config.listen_addr) =>
            result.map_err(|_| "could not bind configured HTTP listener".to_owned())?,
    };
    let (gateway, connect_api, app_semaphore_reader) = match DevConnectGatewayOptions::from_env(
        config.server_kind,
    )? {
        Some(options) => {
            let api_addr = listener
                .local_addr()
                .map_err(|_| "could not inspect HTTP listener for Connect sync".to_owned())?;
            let gateway = tokio::select! {
                biased;
                result = &mut shutdown => { result?; return Ok(()); }
                result = DevConnectGateway::bind(options, local_api_base_url(api_addr)) => result?,
            };
            let app_semaphore_reader = gateway.app_semaphore_reader();
            let api = gateway.connect_api(&config.signing_key, &config.valkey)?;
            (Some(gateway), Some(api), Some(app_semaphore_reader))
        }
        None => (None, None, None),
    };
    let debug_api = DebugApi::from_env(config.server_kind, app_semaphore_reader)?;
    let debug_listener = match &debug_api {
        Some(debug_api) => Some(tokio::select! {
            biased;
            result = &mut shutdown => { result?; return Ok(()); }
            result = debug_api.bind_listener() => result?,
        }),
        None => None,
    };

    if !session.initialize(config, &mut shutdown).await? {
        return Ok(());
    }
    session.set_ui_enabled(!invocation.no_ui);
    session.start_dispatcher();
    session.start_cron_scheduler();
    // Go's dev and self-hosted servers call SDK URLs on any address
    // (devserver.New); set INGEST_SDK_PUBLIC_ONLY=1 to refuse non-public ones.
    let policy = if std::env::var_os("INGEST_SDK_PUBLIC_ONLY").is_some() {
        AddressPolicy::PublicOnly
    } else {
        AddressPolicy::AllowPrivate
    };
    session.set_queue_workers(invocation.queue_workers);
    session.set_tick_millis(invocation.tick_millis);
    session.set_retry_interval_seconds(invocation.retry_interval_seconds);

    let gateway = match (gateway, connect_api) {
        (Some(gateway), Some(api)) => {
            session.install_connect_api(api)?;
            if session.is_direct_worker() {
                session.install_connect_gateway(&gateway)?;
            }
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let gateway_context = context.clone();
            let task = tokio::spawn(async move {
                let shutdown_context = gateway_context.clone();
                let result = gateway
                    .serve(
                        async move { shutdown_context.cancelled().await },
                        started_tx,
                    )
                    .await;
                if result.is_err() {
                    gateway_context.begin_stop();
                }
                result
            });
            let address = tokio::select! {
                biased;
                result = started_rx => result
                    .map_err(|_| "Connect gateway failed before readiness".to_owned())?,
                result = &mut shutdown => {
                    context.begin_stop();
                    result?;
                    let _ = task.await;
                    return Ok(());
                }
            };
            eprintln!("inngest-service Connect gateway ready on {address}");
            Some(task)
        }
        (None, None) => None,
        _ => return Err("Connect startup produced incomplete dependencies".to_owned()),
    };
    let debug_api_task = match (debug_api, debug_listener) {
        (Some(debug_api), Some(listener)) => {
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let debug_context = context.clone();
            let task = tokio::spawn(async move {
                let shutdown_context = debug_context.clone();
                let result = debug_api
                    .serve_on(
                        listener,
                        async move { shutdown_context.cancelled().await },
                        started_tx,
                    )
                    .await;
                if result.is_err() {
                    debug_context.begin_stop();
                }
                result
            });
            let address = tokio::select! {
                biased;
                result = started_rx => result
                    .map_err(|_| "debug gRPC server failed before readiness".to_owned())?,
                result = &mut shutdown => {
                    context.begin_stop();
                    result?;
                    let _ = task.await;
                    if let Some(task) = gateway {
                        let _ = task.await;
                    }
                    return Ok(());
                }
            };
            eprintln!("inngest-service debug gRPC ready on {address}");
            Some(task)
        }
        (None, None) => None,
        _ => return Err("debug startup produced incomplete listener state".to_owned()),
    };

    // Install the Connect response store and start the gateway before the
    // direct queue consumer can claim a Connect function's first SDK request.
    session.start_worker(config, policy)?;
    eprintln!("inngest-service listening on {}", config.listen_addr);
    session.start_polling(config, invocation.polling.clone());
    let (signal_tx, mut signal_rx) = tokio::sync::oneshot::channel();
    let serving = session
        .serve(listener, async move {
            let _ = signal_tx.send(shutdown.await);
        })
        .await;
    if let Ok(Err(error)) = signal_rx.try_recv() {
        context.begin_stop();
        if let Some(task) = debug_api_task {
            let _ = task.await;
        }
        if let Some(task) = gateway {
            let _ = task.await;
        }
        return Err(error);
    }
    context.begin_stop();
    let debug_api_result = match debug_api_task {
        Some(task) => task
            .await
            .map_err(|_| "debug gRPC task stopped unexpectedly".to_owned())?,
        None => Ok(()),
    };
    let gateway_result = match gateway {
        Some(task) => task
            .await
            .map_err(|_| "Connect gateway task stopped unexpectedly".to_owned())?
            .map_err(|_| "Connect gateway stopped with an error".to_owned()),
        None => Ok(()),
    };
    serving.map_err(|error| format!("HTTP service stopped with an error: {error}"))?;
    debug_api_result?;
    gateway_result
}

fn local_api_base_url(address: std::net::SocketAddr) -> String {
    let ip = if address.ip().is_unspecified() {
        match address.ip() {
            std::net::IpAddr::V4(_) => std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            std::net::IpAddr::V6(_) => std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
        }
    } else {
        address.ip()
    };
    format!("http://{}", std::net::SocketAddr::new(ip, address.port()))
}

fn validate_startup(invocation: &CliInvocation) -> Result<(), String> {
    if invocation.direct_worker && invocation.legacy_worker {
        return Err("--direct-worker and --legacy-worker cannot be used together".to_owned());
    }
    if !invocation.legacy_worker {
        native_step_state::queue_consumer::validate_worker_count(invocation.queue_workers)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn shutdown_signal(
    context: ShutdownContext,
) -> Result<impl std::future::Future<Output = Result<(), String>> + Send + 'static, String> {
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|_| "could not register SIGINT handler".to_owned())?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| "could not register SIGTERM handler".to_owned())?;
    Ok(async move {
        let result = {
            #[cfg(unix)]
            {
                tokio::select! {
                    signal = interrupt.recv() => signal
                        .ok_or_else(|| "SIGINT handler closed unexpectedly".to_owned()),
                    signal = terminate.recv() => signal
                        .ok_or_else(|| "SIGTERM handler closed unexpectedly".to_owned()),
                }
            }
            #[cfg(not(unix))]
            {
                tokio::signal::ctrl_c()
                    .await
                    .map_err(|_| "could not receive shutdown signal".to_owned())
            }
        };
        context.begin_stop();
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use inngest_service::{Config, PollOptions, ServerKind, ValkeyConfig};
    use std::{net::SocketAddr, time::Duration};

    #[tokio::test]
    async fn occupied_http_listener_does_not_persist_direct_store_identity() {
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sqlite_path = std::env::temp_dir().join(format!(
            "inngest-direct-listener-conflict-{}.sqlite",
            uuid::Uuid::new_v4()
        ));
        let config = Config {
            listen_addr: occupied.local_addr().unwrap(),
            sqlite_path: sqlite_path.clone(),
            server_kind: ServerKind::Cloud,
            signing_key: "0123456789abcdef".to_owned(),
            event_keys: vec!["event-key".to_owned()],
            valkey: ValkeyConfig {
                host: "127.0.0.1".into(),
                port: 6379,
                username: None,
                password: String::new(),
                connect_timeout: Duration::from_secs(1),
                command_timeout: Duration::from_secs(1),
                uri: None,
            },
        };
        let invocation = CliInvocation {
            config,
            polling: PollOptions {
                urls: Vec::new(),
                poll: false,
                interval: Duration::from_secs(5),
                autodiscover: false,
                ports: Vec::new(),
            },
            queue_workers: 5,
            tick_millis: 150,
            retry_interval_seconds: 0,
            cleanup_sqlite: None,
            direct_worker: true,
            legacy_worker: false,
            no_ui: false,
        };
        let shutdown = ShutdownContext::new();
        let mut session = ServiceSession::new_direct(shutdown.clone());

        let error = run(&mut session, shutdown, &invocation)
            .await
            .expect_err("occupied listener must fail before direct ownership is recorded");

        assert!(
            error.contains("could not bind configured HTTP listener"),
            "{error}"
        );
        assert!(
            !sqlite_path.exists(),
            "a bind failure must not create SQLite or persist direct ownership"
        );
    }

    #[tokio::test]
    async fn invalid_automatic_worker_count_does_not_persist_direct_store_identity() {
        let sqlite_path = std::env::temp_dir().join(format!(
            "inngest-invalid-direct-worker-{}.sqlite",
            uuid::Uuid::new_v4()
        ));
        let config = Config {
            listen_addr: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
            sqlite_path: sqlite_path.clone(),
            server_kind: ServerKind::Dev,
            signing_key: String::new(),
            event_keys: Vec::new(),
            valkey: ValkeyConfig {
                host: "127.0.0.1".into(),
                port: 6379,
                username: None,
                password: String::new(),
                connect_timeout: Duration::from_secs(1),
                command_timeout: Duration::from_secs(1),
                uri: None,
            },
        };
        let invocation = CliInvocation {
            config,
            polling: PollOptions {
                urls: Vec::new(),
                poll: false,
                interval: Duration::from_secs(5),
                autodiscover: false,
                ports: Vec::new(),
            },
            queue_workers: 4,
            tick_millis: 150,
            retry_interval_seconds: 0,
            cleanup_sqlite: None,
            direct_worker: false,
            legacy_worker: false,
            no_ui: false,
        };
        let shutdown = ShutdownContext::new();
        let mut session = ServiceSession::new_auto(shutdown.clone());

        let error = run(&mut session, shutdown, &invocation)
            .await
            .expect_err("automatic startup must reject fewer than five queue workers");

        assert!(error.contains("at least 5 workers"), "{error}");
        assert!(
            !sqlite_path.exists(),
            "invalid automatic CLI configuration must fail before initializing SQLite ownership"
        );
    }
}
