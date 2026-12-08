//! Health server on `HEALTH_PORT` (default 8080).
//!
//! - `GET /health`: 200 once the final server answers, 503 before.
//! - `GET /role`: 200 `{"role":"primary"}` on a server that takes writes.
//!   ClickHouse has no single primary, so every healthy member answers 200.
//!
//! "The final server" matters on first boot: the upstream entrypoint starts a
//! temporary server on loopback to create the database and run init scripts,
//! then stops it and starts the real one. The temporary one answers `/ping`
//! too, so the probe also checks that the wrapper's child has become
//! `clickhouse-server` (the entrypoint replaces itself with the server only
//! for the final start).

use crate::replication::ReplicationState;
use anyhow::{Context, Result};
use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::get, Json, Router};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

pub struct AppState {
    pub http_port: u16,
    /// Pid of the wrapper's child; 0 until it is spawned.
    pub child_pid: AtomicI32,
    client: reqwest::Client,
    /// `Some` on a replica: it is healthy only once it has joined the
    /// cluster and is not behind (replication.rs).
    replication: Option<Arc<ReplicationState>>,
    /// A Keeper node: healthy when Keeper says it is part of an ensemble
    /// with a leader.
    keeper: bool,
}

impl AppState {
    pub fn new(http_port: u16, replication: Option<Arc<ReplicationState>>) -> Self {
        Self {
            http_port,
            child_pid: AtomicI32::new(0),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                // No connection is kept between two pings: a server told to
                // stop waits for every open connection, an idle one too.
                .pool_max_idle_per_host(0)
                .build()
                .expect("a plain HTTP client always builds"),
            replication,
            keeper: false,
        }
    }

    pub fn keeper() -> Self {
        Self { keeper: true, ..Self::new(0, None) }
    }

    pub async fn ready(&self) -> std::result::Result<(), &'static str> {
        if self.keeper {
            return crate::keeper::probe().await;
        }
        self.server_ready().await?;
        match &self.replication {
            Some(replication) => replication.ready(),
            None => Ok(()),
        }
    }

    async fn server_ready(&self) -> std::result::Result<(), &'static str> {
        let pid = self.child_pid.load(Ordering::Relaxed);
        let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
        if pid == 0 || !is_final_server(&cmdline) {
            return Err("clickhouse initializing");
        }
        let url = format!("http://127.0.0.1:{}/ping", self.http_port);
        let request = self.client.get(url);
        // The ping runs to its end in its own task, answer read whole. A
        // prober that hangs up early (HAProxy does) drops this handler, and a
        // ping dropped halfway closes the socket while the server is still
        // writing: the server logs that as an error, on every such probe.
        let ping = tokio::spawn(async move {
            let response = request.send().await.ok()?;
            let answered = response.status().is_success();
            response.bytes().await.ok()?;
            Some(answered)
        });
        match ping.await {
            Ok(Some(true)) => Ok(()),
            _ => Err("clickhouse not answering"),
        }
    }
}

/// Whether a `/proc/<pid>/cmdline` belongs to the server itself rather than
/// to the entrypoint script still preparing it.
pub fn is_final_server(cmdline: &[u8]) -> bool {
    let argv0 = cmdline.split(|b| *b == 0).next().unwrap_or_default();
    let name = argv0.rsplit(|b| *b == b'/').next().unwrap_or_default();
    name == b"clickhouse-server"
}

async fn health(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match state.ready().await {
        Ok(()) => (StatusCode::OK, "ok"),
        Err(reason) => (StatusCode::SERVICE_UNAVAILABLE, reason),
    }
}

async fn role(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match state.ready().await {
        Ok(()) => (StatusCode::OK, Json(serde_json::json!({ "role": "primary" }))),
        Err(reason) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "role": "unknown", "reason": reason })),
        ),
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/role", get(role))
        .with_state(state)
}

async fn serve(health_port: u16, state: Arc<AppState>) -> Result<()> {
    // The IPv6 unspecified address: Railway's private network is IPv6, and a
    // Linux dual-stack socket takes IPv4 connections on the same listener.
    let addr = SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 0], health_port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .context("health server bind failed")?;
    info!(port = health_port, "health server listening");
    axum::serve(listener, router(state))
        .await
        .context("health server exited")
}

/// Run the health server for the life of the container, rebinding after a
/// failure: the database must not go down because its probe endpoint did.
pub async fn run_forever(health_port: u16, state: Arc<AppState>) {
    loop {
        if let Err(e) = serve(health_port, state.clone()).await {
            error!(error = %format!("{e:#}"), "health server failed, restarting it");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_server_process_counts_as_final() {
        assert!(is_final_server(b"clickhouse-server\0--config-file=/etc/x.xml\0"));
        assert!(is_final_server(b"/usr/bin/clickhouse-server\0"));
        assert!(!is_final_server(b"/bin/bash\0/entrypoint.sh\0"));
        assert!(!is_final_server(b"clickhouse\0su\x00101:101\0clickhouse-server\0"));
        assert!(!is_final_server(b""));
    }

    async fn get_status(state: Arc<AppState>, path: &str) -> (StatusCode, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(state)).await });
        let response = reqwest::get(format!("http://{addr}{path}")).await.unwrap();
        (response.status(), response.text().await.unwrap())
    }

    #[tokio::test]
    async fn before_the_server_is_spawned_both_probes_answer_503() {
        let state = Arc::new(AppState::new(1, None));
        let (status, body) = get_status(state.clone(), "/health").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "clickhouse initializing");

        let (status, body) = get_status(state, "/role").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({ "role": "unknown", "reason": "clickhouse initializing" })
        );
    }
}
