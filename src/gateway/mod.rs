//! `ruvio gateway`: HTTP in front of RESP, for places where only HTTP gets in.
//!
//! A separate process, started by hand or by a server with `http_address` ([`supervise`]). It
//! reaches the server only through RESP, like any client, so the shard threads never see HTTP
//! and a fault here leaves the data alone. The API is described in `docs/HTTP_GATEWAY.md`.

mod backend;
mod http;
mod json;
pub mod supervise;
mod websocket;

use std::{io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
};

use crate::ShutdownToken;

/// How long open requests may take to finish after a stop is requested.
const DRAIN: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub address: SocketAddr,
    /// `host:port` of the server.
    pub backend: String,
    /// PEM file with the CA of the server's certificate; set, the gateway dials TLS.
    pub backend_ca: Option<PathBuf>,
    /// RESP connections per credential; requests share them.
    pub connections: usize,
    pub threads: usize,
    pub max_body_bytes: usize,
    pub max_batch: usize,
    pub max_connections: usize,
    pub max_requests: usize,
    /// WebSockets at once; each one has its own connection to the server.
    pub max_websockets: usize,
    pub timeout: Duration,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);

        Self {
            address: SocketAddr::from(([127, 0, 0, 1], 8080)),
            backend: "127.0.0.1:6379".into(),
            backend_ca: None,
            connections: 2,
            threads: cores.min(4),
            max_body_bytes: 1024 * 1024,
            max_batch: 1000,
            max_connections: 4096,
            max_requests: 1024,
            max_websockets: 1024,
            timeout: Duration::from_secs(30),
        }
    }
}

impl GatewayConfig {
    /// Applies the `RUVIO_GATEWAY_*` variables `get` finds.
    pub fn apply_environment(
        &mut self,
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<(), String> {
        let count = |name: &str, slot: &mut usize| -> Result<(), String> {
            if let Some(text) = get(name) {
                *slot = text
                    .parse()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| format!("{name} must be a number above 0"))?;
            }

            Ok(())
        };

        count("RUVIO_GATEWAY_CONNECTIONS", &mut self.connections)?;
        count("RUVIO_GATEWAY_THREADS", &mut self.threads)?;
        count("RUVIO_GATEWAY_MAX_BODY_BYTES", &mut self.max_body_bytes)?;
        count("RUVIO_GATEWAY_MAX_BATCH", &mut self.max_batch)?;
        count("RUVIO_GATEWAY_MAX_CONNECTIONS", &mut self.max_connections)?;
        count("RUVIO_GATEWAY_MAX_REQUESTS", &mut self.max_requests)?;
        count("RUVIO_GATEWAY_MAX_WEBSOCKETS", &mut self.max_websockets)?;
        let mut timeout_ms = self.timeout.as_millis() as usize;

        count("RUVIO_GATEWAY_TIMEOUT_MS", &mut timeout_ms)?;
        self.timeout = Duration::from_millis(timeout_ms as u64);
        if let Some(address) = get("RUVIO_GATEWAY_ADDR") {
            self.set_address(&address)?;
        }
        if let Some(backend) = get("RUVIO_GATEWAY_BACKEND") {
            self.backend = backend;
        }
        if let Some(ca) = get("RUVIO_GATEWAY_BACKEND_CA").filter(|ca| !ca.is_empty()) {
            self.backend_ca = Some(ca.into());
        }

        Ok(())
    }

    pub fn set_address(&mut self, text: &str) -> Result<(), String> {
        self.address = text
            .parse()
            .map_err(|_| format!("gateway address {text:?} must be a numeric socket address"))?;

        Ok(())
    }
}

/// Serves until `shutdown` is requested, then lets open requests finish.
pub fn run(config: GatewayConfig, shutdown: ShutdownToken) -> io::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.threads)
        .thread_name("ruvio-http")
        .enable_all()
        .build()?
        .block_on(serve(config, shutdown))
}

async fn serve(config: GatewayConfig, shutdown: ShutdownToken) -> io::Result<()> {
    let listener = TcpListener::bind(config.address).await?;
    let stopping = watch::Sender::new(false);
    let gateway = Arc::new(http::Gateway::new(&config, stopping.subscribe())?);
    let connections = Arc::new(Semaphore::new(config.max_connections));
    let mut server = http1::Builder::new();

    // The timer also ends a connection that stays idle between requests.
    server
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(120))
        .max_buf_size(64 * 1024);
    tracing::info!(address = %config.address, backend = %config.backend, "http gateway listening");

    let stop = async {
        while !shutdown.is_requested() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::pin!(stop);

    loop {
        let accept = async {
            let permit = Arc::clone(&connections).acquire_owned().await;

            (permit, listener.accept().await)
        };
        let (permit, accepted) = tokio::select! {
            accepted = accept => accepted,
            () = &mut stop => break,
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(error) => {
                // Out of file descriptors, for example; give open connections time to end.
                tracing::warn!(%error, "http accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let serving = Arc::clone(&gateway);
        let mut stop = stopping.subscribe();
        let connection = server
            .serve_connection(
                TokioIo::new(stream),
                service_fn(move |request| {
                    let gateway = Arc::clone(&serving);

                    async move { Ok::<_, std::convert::Infallible>(gateway.handle(request).await) }
                }),
            )
            .with_upgrades();

        tokio::spawn(async move {
            let _permit = permit;
            tokio::pin!(connection);

            tokio::select! {
                _ = connection.as_mut() => return,
                _ = stop.wait_for(|stop| *stop) => {}
            }
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        });
    }

    drop(listener);
    stopping.send_replace(true);
    let drained = async {
        // Every permit back means that nothing is open.
        let _ = connections
            .acquire_many(config.max_connections as u32)
            .await;
        gateway.websockets_closed(config.max_websockets).await;
    };

    if tokio::time::timeout(DRAIN, drained).await.is_err() {
        tracing::warn!("http gateway stopped with requests still open");
    }

    Ok(())
}
