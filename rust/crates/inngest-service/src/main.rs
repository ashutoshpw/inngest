use inngest_service::{
    ServiceSession, ShutdownContext,
    cli::{self, CliInvocation},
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
    let invocation = match cli::parse() {
        Ok(Some(invocation)) => invocation,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            println!("{error}");
            return ExitCode::FAILURE;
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
    } else {
        ServiceSession::new(context.clone())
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

async fn run(
    session: &mut ServiceSession,
    context: ShutdownContext,
    invocation: &CliInvocation,
) -> Result<(), String> {
    let config = &invocation.config;
    let mut shutdown = Box::pin(shutdown_signal(context.clone())?);
    if !session.initialize(config, &mut shutdown).await? {
        return Ok(());
    }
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
    session.start_worker(config, policy)?;
    let listener = tokio::select! {
        biased;
        result = &mut shutdown => { result?; return Ok(()); }
        result = TcpListener::bind(config.listen_addr) =>
            result.map_err(|_| "could not bind configured HTTP listener".to_owned())?,
    };
    eprintln!("inngest-service listening on {}", config.listen_addr);
    session.start_polling(config, invocation.polling.clone());
    let (signal_tx, mut signal_rx) = tokio::sync::oneshot::channel();
    let serving = session
        .serve(listener, async move {
            let _ = signal_tx.send(shutdown.await);
        })
        .await;
    if let Ok(Err(error)) = signal_rx.try_recv() {
        return Err(error);
    }
    serving.map_err(|error| format!("HTTP service stopped with an error: {error}"))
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
