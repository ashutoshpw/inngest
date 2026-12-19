use crate::config::ValkeyConfig;
use redis::{AsyncConnectionConfig, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
};

pub struct ValkeyProbe {
    requests: mpsc::Sender<oneshot::Sender<Result<(), String>>>,
    in_progress: Mutex<()>,
    closed: watch::Sender<bool>,
    worker: JoinHandle<()>,
}

impl ValkeyProbe {
    pub async fn connect(config: &ValkeyConfig) -> Result<Self, String> {
        let mut redis_settings = RedisConnectionInfo::default()
            .set_password(config.password.clone())
            .set_protocol(ProtocolVersion::RESP2)
            .set_skip_set_lib_name();
        if let Some(username) = &config.username {
            redis_settings = redis_settings.set_username(username.clone());
        }

        let info = (config.host.clone(), config.port)
            .into_connection_info()
            .map_err(|_| "invalid Valkey host or port".to_owned())?
            .set_redis_settings(redis_settings);
        let client = redis::Client::open(info)
            .map_err(|_| "unable to configure authenticated Valkey client".to_owned())?;
        // The connection deadline covers DNS, TCP and authentication, including a
        // peer that accepts TCP but never answers AUTH.
        let settings = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(config.connect_timeout))
            .set_response_timeout(Some(config.command_timeout));
        let mut connection = None;
        check(&client, &settings, config.command_timeout, &mut connection).await?;

        let (requests, mut incoming) = mpsc::channel::<oneshot::Sender<Result<(), String>>>(1);
        let command_timeout = config.command_timeout;
        let worker = tokio::spawn(async move {
            while let Some(mut reply) = incoming.recv().await {
                let result = tokio::select! {
                    biased;
                    _ = reply.closed() => {
                        connection.take();
                        continue;
                    }
                    result = check(&client, &settings, command_timeout, &mut connection) => result,
                };
                let _ = reply.send(result);
            }
        });
        let (closed, _) = watch::channel(false);
        Ok(Self {
            requests,
            in_progress: Mutex::new(()),
            closed,
            worker,
        })
    }

    pub async fn ping(self: &Arc<Self>) -> Result<(), String> {
        // Subscribe before checking the value: close cannot be lost between the
        // initial check and waiting for a command or authentication response.
        let mut closed = self.closed.subscribe();
        if *closed.borrow_and_update() {
            return Err("Valkey probe is closed".to_owned());
        }
        let _in_progress = self
            .in_progress
            .try_lock()
            .map_err(|_| "Valkey probe is already in progress".to_owned())?;
        let (reply, response) = oneshot::channel();
        self.requests
            .try_send(reply)
            .map_err(|_| "Valkey health check unavailable".to_owned())?;
        tokio::select! {
            biased;
            _ = closed.changed() => Err("Valkey probe is closed".to_owned()),
            result = response => result.map_err(|_| "Valkey health check failed".to_owned())?,
        }
    }

    pub fn close(&self) {
        self.closed.send_replace(true);
        // No I/O lock is acquired here. Aborting drops the worker's sole
        // connection; redis's canonical constructor attaches an abort-on-drop
        // handle, so its driver is cancelled even with an unanswered command.
        // Socket release completes when Tokio next schedules those cancellations.
        self.worker.abort();
    }

    #[cfg(test)]
    pub(super) fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }
}

impl Drop for ValkeyProbe {
    fn drop(&mut self) {
        self.close();
    }
}

async fn check(
    client: &redis::Client,
    settings: &AsyncConnectionConfig,
    command_timeout: Duration,
    connection: &mut Option<redis::aio::MultiplexedConnection>,
) -> Result<(), String> {
    if connection.is_none() {
        *connection = Some(
            client
                .get_multiplexed_async_connection_with_config(settings)
                .await
                .map_err(|_| "Valkey connection or authentication failed".to_owned())?,
        );
    }
    let result = tokio::time::timeout(
        command_timeout,
        redis::cmd("PING")
            .query_async::<String>(connection.as_mut().expect("connection opened above")),
    )
    .await;
    if matches!(result, Ok(Ok(ref reply)) if reply == "PONG") {
        Ok(())
    } else {
        connection.take();
        Err("authenticated Valkey PING failed".to_owned())
    }
}

/// A fresh authenticated connection for reading queue data (the probe's own
/// connection only answers PING).
pub(crate) async fn data_connection(
    config: &ValkeyConfig,
) -> Result<redis::aio::MultiplexedConnection, String> {
    let mut redis_settings = RedisConnectionInfo::default()
        .set_password(config.password.clone())
        .set_protocol(ProtocolVersion::RESP2)
        .set_skip_set_lib_name();
    if let Some(username) = &config.username {
        redis_settings = redis_settings.set_username(username.clone());
    }
    let info = (config.host.clone(), config.port)
        .into_connection_info()
        .map_err(|_| "invalid Valkey host or port".to_owned())?
        .set_redis_settings(redis_settings);
    let client = redis::Client::open(info).map_err(|error| format!("valkey client: {error}"))?;
    let settings = AsyncConnectionConfig::new()
        .set_connection_timeout(Some(config.connect_timeout))
        .set_response_timeout(Some(config.command_timeout));
    client
        .get_multiplexed_async_connection_with_config(&settings)
        .await
        .map_err(|error| format!("valkey connect: {error}"))
}
