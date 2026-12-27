//! The real service against `INGEST_REDIS_URI`: a `rediss://` server behind a
//! TLS terminator in front of an isolated Valkey.
#![cfg(unix)]

mod support;

use axum::{Router, routing::post};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use support::Store;
use tokio_rustls::{TlsAcceptor, rustls};

const SIGNING_KEY: &str = "0123456789abcdef";

struct Service(Child);

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_address() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn spawn(dir: &Path, listen: SocketAddr, uri: &str, root: Option<&Path>) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_inngest"));
    command
        .arg("start")
        .env_clear()
        .env("INGEST_LISTEN_ADDR", listen.to_string())
        .env("INGEST_SQLITE_PATH", dir.join("state.sqlite"))
        .env("INGEST_SIGNING_KEY", SIGNING_KEY)
        .env("INGEST_EVENT_KEYS", "event-key")
        .env("INGEST_REDIS_URI", uri)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(root) = root {
        // The system trust store, replaced by the test certificate.
        command.env("SSL_CERT_FILE", root);
    }
    Service(command.spawn().unwrap())
}

/// A blocking HTTP/1.1 exchange; `None` while nothing is listening.
fn http(address: SocketAddr, method: &str, path: &str, body: &str) -> Option<(u16, Value)> {
    let mut stream = TcpStream::connect(address).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {SIGNING_KEY}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.split(' ').nth(1)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    Some((status, serde_json::from_str(body).unwrap_or_default()))
}

async fn request(
    address: SocketAddr,
    method: &'static str,
    path: String,
    body: String,
) -> Option<(u16, Value)> {
    tokio::task::spawn_blocking(move || http(address, method, &path, &body))
        .await
        .unwrap()
}

async fn healthy(service: &mut Service, address: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some((200, _)) = request(address, "GET", "/health".into(), String::new()).await {
            return;
        }
        assert!(service.0.try_wait().unwrap().is_none(), "service exited");
        assert!(Instant::now() < deadline, "service never became healthy");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn tls_terminator(backend: SocketAddr, root: &Path) -> u16 {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    std::fs::write(root, certified.cert.pem()).unwrap();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certified.cert.der().clone()], key.into())
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut client) = acceptor.accept(stream).await else {
                    return;
                };
                let mut server = tokio::net::TcpStream::connect(backend).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    port
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_completes_over_rediss_on_a_selected_database() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root.pem");
    let port = tls_terminator(store.config.address, &root).await;

    let stub = Router::new().route(
        "/serve",
        post(|| async {
            (
                [
                    ("x-inngest-sdk", "js:v3.0.0"),
                    ("x-inngest-req-version", "1"),
                ],
                r#"{"hello":"tls"}"#,
            )
        }),
    );
    let sdk = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/serve", sdk.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(sdk, stub).await.unwrap() });

    let uri = format!(
        "rediss://:{}@localhost:{port}/3?dial_timeout=5s",
        store.config.password
    );
    let listen = free_address();
    let mut service = spawn(dir.path(), listen, &uri, Some(&root));
    healthy(&mut service, listen).await;

    let registration = json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0",
        "framework":"test", "appName":"uri",
        "functions":[{"id":"uri-function", "name":"URI", "triggers":[{"event":"uri/event"}],
            "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
        "headers":{}, "capabilities":{}});
    let (status, _) = request(
        listen,
        "POST",
        "/fn/register".into(),
        registration.to_string(),
    )
    .await
    .unwrap();
    assert_eq!(status, 200);
    let event = json!({"id":"evt-uri", "name":"uri/event", "data":{}}).to_string();
    let (status, _) = request(listen, "POST", "/e/event-key".into(), event)
        .await
        .unwrap();
    assert_eq!(status, 200);

    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite://{}",
        dir.path().join("state.sqlite").display()
    ))
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let output: Option<String> = sqlx::query_scalar("SELECT output FROM function_finishes")
            .fetch_optional(&pool)
            .await
            .unwrap();
        if let Some(output) = output {
            assert_eq!(
                serde_json::from_str::<Value>(&output).unwrap(),
                json!({"hello":"tls"})
            );
            break;
        }
        assert!(Instant::now() < deadline, "run never completed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Everything went to the database the URI names.
    let mut connection = store.connection().await;
    let size: i64 = redis::cmd("DBSIZE")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(size, 0, "keys leaked into database 0");
    let _: () = redis::cmd("SELECT")
        .arg(3)
        .query_async(&mut connection)
        .await
        .unwrap();
    let size: i64 = redis::cmd("DBSIZE")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(size > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_untrusted_certificate_needs_skip_verify() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let port = tls_terminator(store.config.address, &dir.path().join("root.pem")).await;
    let uri = format!("rediss://:{}@localhost:{port}", store.config.password);

    let mut refused = spawn(dir.path(), free_address(), &uri, None);
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(status) = refused.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "an untrusted server was used");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!status.success());

    let listen = free_address();
    let mut service = spawn(dir.path(), listen, &format!("{uri}?skip_verify=true"), None);
    healthy(&mut service, listen).await;
}
