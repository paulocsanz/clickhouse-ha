//! Entrypoint of the ClickHouse container.
//!
//! Boot sequence:
//!   1. Anything that is not a server start (`clickhouse-client`, a shell)
//!      goes straight to the upstream entrypoint, untouched.
//!   2. Read the configuration; refuse to boot without a password.
//!   3. Make sure the TLS certificate is on the volume (tls.rs).
//!   4. Write the server drop-in: console JSON logs, TLS listeners
//!      (server_config.rs).
//!   5. Start the health server (/health, /role), 503 until the server answers.
//!   6. Spawn the upstream entrypoint and supervise it.

mod config;
mod health_server;
mod logs;
mod process_manager;
mod server_config;
mod tls;

use anyhow::Result;
use common::init_logging;
use config::Config;
use health_server::AppState;
use std::os::unix::process::CommandExt;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tracing::error;

/// The upstream entrypoint starts the server when it gets no arguments or
/// server flags (`--...`); anything else is another program to run.
fn is_server_start(args: &[String]) -> bool {
    args.first().is_none_or(|first| first.starts_with("--"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !is_server_start(&args) {
        let err = std::process::Command::new(process_manager::UPSTREAM_ENTRYPOINT)
            .args(&args)
            .exec();
        return Err(err.into());
    }

    let _guard = init_logging("clickhouse-wrapper");

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(e) => {
            error!(error = %format!("{e:#}"), "refusing to start");
            std::process::exit(1);
        }
    };

    let tls_files = match &config.tls {
        Some(tls) => Some(tls::ensure(&config.data_dir, tls)?),
        None => None,
    };
    server_config::write(&config, tls_files.as_ref())?;

    let state = Arc::new(AppState::new(config.http_port));
    tokio::spawn(health_server::run_forever(config.health_port, state.clone()));

    let child = process_manager::spawn_server(&args)?;
    if let Some(pid) = child.id() {
        state.child_pid.store(pid as i32, Ordering::Relaxed);
    }
    process_manager::supervise(child, Duration::from_secs(config.shutdown_timeout_secs)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    #[test]
    fn no_arguments_or_server_flags_start_the_server() {
        assert!(is_server_start(&args(&[])));
        assert!(is_server_start(&args(&["--", "--listen_host=127.0.0.1"])));
        assert!(is_server_start(&args(&["--max_connections=100"])));
    }

    #[test]
    fn another_program_is_passed_to_the_upstream_entrypoint() {
        assert!(!is_server_start(&args(&["clickhouse-client"])));
        assert!(!is_server_start(&args(&["bash", "-c", "true"])));
    }
}
