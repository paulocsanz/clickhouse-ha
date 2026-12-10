//! Health server on `HEALTH_PORT` (default 8080).
//!
//! - `GET /health`: 200 once the final server answers, 503 before.
//! - `GET /role`: 200 `{"role":"primary"}` on the one node the platform may
//!   keep alone. Every replica takes writes, so "primary" here does not mean
//!   "the writer": it is the node a revert to standalone keeps (the first
//!   replica), and only while it holds everything the others hold. Any other
//!   replica answers 503 `{"role":"replica"}`, and so does the first one
//!   while it lags. A server with no replication answers 200 when healthy.
//! - `POST /tls/sign`: on the first replica of a cluster only, a certificate
//!   for another replica's key, signed by the cluster's CA (tls.rs). Asked
//!   with the cluster's token; 404 everywhere else.
//!
//! "The final server" matters on first boot: the upstream entrypoint starts a
//! temporary server on loopback to create the database and run init scripts,
//! then stops it and starts the real one. The temporary one answers `/ping`
//! too, so the probe also checks that the wrapper's child has become
//! `clickhouse-server` (the entrypoint replaces itself with the server only
//! for the final start).

use crate::client::Client;
use crate::replication::{first_replica_lag, ReplicationState};
use crate::tls::{SignError, SignRequest, Signer, SIGN_PATH};
use anyhow::{Context, Result};
use axum::{
    extract::State,
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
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
    /// `Some` on the first replica of a cluster.
    signer: Option<Arc<Signer>>,
    member: Member,
    /// True while a table conversion is unfinished (conversion.rs).
    converting: Arc<AtomicBool>,
}

/// Which node this is, for `/role`.
pub enum Member {
    /// No replication: the only server.
    Alone,
    /// The first replica of a cluster, asked over loopback whether it lags.
    First(Client),
    /// A replica added to the first one.
    Added,
}

/// How long `/role` waits for the first replica's lag query. The query reads
/// Keeper for every replicated table; a slow answer is no answer.
const LAG_CHECK_TIMEOUT: Duration = Duration::from_secs(3);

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
            signer: None,
            member: Member::Alone,
            converting: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_signer(self, signer: Option<Arc<Signer>>) -> Self {
        Self { signer, ..self }
    }

    pub fn with_member(self, member: Member) -> Self {
        Self { member, ..self }
    }

    pub fn with_conversion(self, converting: Arc<AtomicBool>) -> Self {
        Self { converting, ..self }
    }

    pub fn keeper() -> Self {
        Self { keeper: true, ..Self::new(0, None) }
    }

    pub async fn ready(&self) -> std::result::Result<(), &'static str> {
        if self.keeper {
            return crate::keeper::probe().await;
        }
        self.server_ready().await?;
        // A table that is being converted holds only part of its rows.
        if self.converting.load(Ordering::Relaxed) {
            return Err("converting tables");
        }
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

async fn role(State(state): State<Arc<AppState>>) -> Response {
    let answer = |status, body| (status, Json(body)).into_response();
    if let Err(reason) = state.ready().await {
        return answer(
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({ "role": "unknown", "reason": reason }),
        );
    }
    let primary = serde_json::json!({ "role": "primary" });
    match &state.member {
        Member::Alone => answer(StatusCode::OK, primary),
        Member::Added => {
            answer(StatusCode::SERVICE_UNAVAILABLE, serde_json::json!({ "role": "replica" }))
        }
        Member::First(client) => {
            match tokio::time::timeout(LAG_CHECK_TIMEOUT, first_replica_lag(client)).await {
                Ok(Ok(None)) => answer(StatusCode::OK, primary),
                Ok(Ok(Some(reason))) => answer(
                    StatusCode::SERVICE_UNAVAILABLE,
                    serde_json::json!({ "role": "replica", "reason": reason }),
                ),
                // Not known to hold everything: not the node to keep alone.
                Ok(Err(_)) | Err(_) => answer(
                    StatusCode::SERVICE_UNAVAILABLE,
                    serde_json::json!({ "role": "unknown", "reason": "could not check the other replicas" }),
                ),
            }
        }
    }
}

/// The body is read as text and parsed only for a caller that showed the
/// token: nobody else gets this node to parse anything.
async fn sign(State(state): State<Arc<AppState>>, headers: HeaderMap, body: String) -> Response {
    let Some(signer) = state.signer.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let shown = headers.get(AUTHORIZATION).and_then(|value| value.to_str().ok());
    if !signer.authorized(shown) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(request) = serde_json::from_str::<SignRequest>(&body) else {
        return (StatusCode::BAD_REQUEST, "not a signing request").into_response();
    };
    match tokio::task::spawn_blocking(move || signer.sign(&request)).await {
        Ok(Ok(signed)) => Json(signed).into_response(),
        Ok(Err(SignError::Refused(reason))) => (StatusCode::BAD_REQUEST, reason).into_response(),
        Ok(Err(SignError::Failed(e))) => {
            error!(error = %format!("{e:#}"), "could not sign a replica's certificate");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/role", get(role))
        .route(SIGN_PATH, post(sign))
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

    async fn post_sign(state: Arc<AppState>, bearer: Option<&str>, body: &str) -> StatusCode {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(state)).await });
        let mut request = reqwest::Client::new()
            .post(format!("http://{addr}{SIGN_PATH}"))
            .body(body.to_string());
        if let Some(token) = bearer {
            request = request.bearer_auth(token);
        }
        request.send().await.unwrap().status()
    }

    #[tokio::test]
    async fn signing_is_absent_without_a_signer_and_closed_without_the_token() {
        let alone = Arc::new(AppState::new(1, None));
        assert_eq!(post_sign(alone, Some("token"), "{}").await, StatusCode::NOT_FOUND);

        let signer = Arc::new(Signer::new(std::path::Path::new("/nowhere"), 820, "token".into()));
        let first = || Arc::new(AppState::new(1, None).with_signer(Some(signer.clone())));
        assert_eq!(post_sign(first(), None, "{}").await, StatusCode::UNAUTHORIZED);
        assert_eq!(post_sign(first(), Some("other"), "{}").await, StatusCode::UNAUTHORIZED);
        // With the token, what is not a request is refused before `openssl` runs.
        assert_eq!(post_sign(first(), Some("token"), "{}").await, StatusCode::BAD_REQUEST);
        let bad = r#"{"csr":"x","hostnames":["localhost"]}"#;
        assert_eq!(post_sign(first(), Some("token"), bad).await, StatusCode::BAD_REQUEST);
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
