use std::{future::Future, net::SocketAddr, sync::Arc};

use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};
use uuid::Uuid;

use crate::ServerKind;

pub(crate) mod proto {
    tonic::include_proto!("debug.v1");
}

pub type AppSemaphoreReader = Arc<dyn Fn(Uuid, Uuid) -> Result<(i64, i64), String> + Send + Sync>;

#[derive(Clone)]
pub struct DebugApi {
    listen_addr: SocketAddr,
    app_semaphore_reader: AppSemaphoreReader,
}

impl DebugApi {
    pub fn from_env(
        server_kind: ServerKind,
        app_semaphore_reader: Option<AppSemaphoreReader>,
    ) -> Result<Option<Self>, String> {
        let enabled = server_kind == ServerKind::Dev
            && std::env::var_os("DEBUG").is_some_and(|value| !value.is_empty());
        if !enabled {
            return Ok(None);
        }

        let listen = std::env::var("INGEST_DEBUG_API_LISTEN_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:7777".to_owned());
        let listen_addr = listen
            .parse::<SocketAddr>()
            .map_err(|_| "INGEST_DEBUG_API_LISTEN_ADDR must be an IP:port address".to_owned())?;
        let app_semaphore_reader =
            app_semaphore_reader.unwrap_or_else(|| Arc::new(|_, _| Ok((0, 0))));
        Ok(Some(Self {
            listen_addr,
            app_semaphore_reader,
        }))
    }

    pub async fn bind_listener(&self) -> Result<TcpListener, String> {
        TcpListener::bind(self.listen_addr)
            .await
            .map_err(|_| "could not bind configured debug gRPC listener".to_owned())
    }

    pub async fn serve<F>(
        self,
        shutdown: F,
        started: oneshot::Sender<SocketAddr>,
    ) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let listener = self.bind_listener().await?;
        self.serve_on(listener, shutdown, started).await
    }

    pub async fn serve_on<F>(
        self,
        listener: TcpListener,
        shutdown: F,
        started: oneshot::Sender<SocketAddr>,
    ) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let address = listener
            .local_addr()
            .map_err(|_| "could not inspect debug gRPC listener".to_owned())?;
        let _ = started.send(address);
        Server::builder()
            .add_service(proto::debug_server::DebugServer::new(self))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
            .await
            .map_err(|_| "debug gRPC server stopped with an error".to_owned())
    }
}

#[tonic::async_trait]
impl proto::debug_server::Debug for DebugApi {
    async fn get_app_semaphore_level(
        &self,
        request: Request<proto::AppSemaphoreLevelRequest>,
    ) -> Result<Response<proto::SemaphoreLevelResponse>, Status> {
        let request = request.into_inner();
        let account_id = Uuid::parse_str(&request.account_id)
            .map_err(|_| Status::invalid_argument("invalid account_id"))?;
        let app_id = Uuid::parse_str(&request.app_id)
            .map_err(|_| Status::invalid_argument("invalid app_id"))?;
        let (capacity, usage) = (self.app_semaphore_reader)(account_id, app_id)
            .map_err(|_| Status::unavailable("app semaphore state is unavailable"))?;
        Ok(Response::new(proto::SemaphoreLevelResponse {
            level: Some(proto::SemaphoreLevel {
                name: format!("app:{app_id}"),
                key: request.key,
                capacity,
                usage,
                remaining: capacity - usage,
            }),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn app_semaphore_debug_method_returns_registry_capacity_and_usage() {
        let api = DebugApi {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            app_semaphore_reader: Arc::new(|_, _| Ok((1, 1))),
        };
        let response = <DebugApi as proto::debug_server::Debug>::get_app_semaphore_level(
            &api,
            Request::new(proto::AppSemaphoreLevelRequest {
                account_id: "00000000-0000-4000-a000-000000000000".to_owned(),
                app_id: "11111111-1111-4111-8111-111111111111".to_owned(),
                key: String::new(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        let level = response.level.unwrap();
        assert_eq!(level.name, "app:11111111-1111-4111-8111-111111111111");
        assert_eq!(level.capacity, 1);
        assert_eq!(level.usage, 1);
        assert_eq!(level.remaining, 0);
    }

    #[tokio::test]
    async fn app_semaphore_debug_method_rejects_malformed_ids() {
        let api = DebugApi {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            app_semaphore_reader: Arc::new(|_, _| Ok((0, 0))),
        };
        let result = <DebugApi as proto::debug_server::Debug>::get_app_semaphore_level(
            &api,
            Request::new(proto::AppSemaphoreLevelRequest {
                account_id: "bad".to_owned(),
                app_id: "11111111-1111-4111-8111-111111111111".to_owned(),
                key: String::new(),
            }),
        )
        .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
