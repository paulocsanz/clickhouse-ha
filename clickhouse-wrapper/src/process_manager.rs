//! Supervision of the ClickHouse server process.
//!
//! The wrapper spawns the upstream entrypoint, which prepares the data
//! directory, writes the user from `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`,
//! runs first-boot initialization and then replaces itself with the server.
//! The container lives and dies with that child.

use crate::logs;
use anyhow::{Context, Result};
use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::{Child, Command};
use tokio::signal::unix::{signal, SignalKind};
use tracing::{error, info, warn};

pub const UPSTREAM_ENTRYPOINT: &str = "/entrypoint.sh";

/// Spawn `/entrypoint.sh [args...]`. With replication on, the entrypoint must
/// not create `CLICKHOUSE_DB`: it would be a plain database, and the wrapper
/// creates it replicated (replication.rs).
pub fn spawn_server(args: &[String], replicated: bool) -> Result<Child> {
    info!(?args, "starting the upstream entrypoint");
    let mut command = Command::new(UPSTREAM_ENTRYPOINT);
    command.args(args);
    if replicated {
        command.env_remove("CLICKHOUSE_DB");
    }
    spawn(command)
}

/// Spawn another program the wrapper supervises (Keeper, HAProxy).
pub fn spawn_program(program: &str, args: &[String]) -> Result<Child> {
    info!(program, ?args, "starting");
    let mut command = Command::new(program);
    command.args(args);
    spawn(command)
}

/// stderr is piped so a ClickHouse console log can be relayed in the
/// platform's shape (logs.rs); stdout is inherited.
fn spawn(mut command: Command) -> Result<Child> {
    let mut child = command
        .stderr(Stdio::piped())
        .kill_on_drop(false)
        .spawn()
        .context("failed to spawn the process")?;
    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(logs::relay(stderr));
    }
    Ok(child)
}

/// Forward SIGTERM/SIGINT to the server and wait for it to stop; exit with a
/// failure code if it stops on its own.
pub async fn supervise(mut child: Child, shutdown_timeout: Duration) -> Result<()> {
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    tokio::select! {
        status = child.wait() => {
            let code = match status {
                Ok(s) => {
                    error!(code = s.code(), "the process exited unexpectedly");
                    s.code().unwrap_or(1)
                }
                Err(e) => {
                    error!(error = %format!("{e:#}"), "wait error");
                    1
                }
            };
            // An unasked exit must never look like success: under an
            // on-failure restart policy a clean 0 here would leave the
            // database down until someone redeploys.
            std::process::exit(if code == 0 { 1 } else { code });
        }
        _ = sigterm.recv() => info!("received SIGTERM, shutting down"),
        _ = sigint.recv() => info!("received SIGINT, shutting down"),
    }

    stop(&mut child, shutdown_timeout).await;
    std::process::exit(0);
}

/// SIGTERM the process and wait for it to end; kill it after `timeout`.
pub async fn stop(child: &mut Child, timeout: Duration) {
    let Some(pid) = child.id().map(|id| Pid::from_raw(id as i32)) else {
        // Already reaped.
        return;
    };
    let _ = signal::kill(pid, Signal::SIGTERM);
    tokio::select! {
        _ = child.wait() => {}
        _ = tokio::time::sleep(timeout) => {
            warn!("the process did not exit in time, killing it");
            let _ = child.kill().await;
        }
    }
}
