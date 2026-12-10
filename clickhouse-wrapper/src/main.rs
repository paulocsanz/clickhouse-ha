//! Entrypoint of the ClickHouse container.
//!
//! `CLICKHOUSE_MODE` picks what the container is: the server (default), a
//! Keeper node (keeper.rs) or the HAProxy edge (edge.rs).
//!
//! Boot sequence of the server:
//!   1. Anything that is not a server start (`clickhouse-client`, a shell)
//!      goes straight to the upstream entrypoint, untouched.
//!   2. Read the configuration; refuse to boot without a password.
//!   3. Make sure the TLS certificate is on the volume (tls.rs). In a
//!      cluster the first replica's CA signs for every replica.
//!   4. Write the server drop-in: console JSON logs, TLS listeners
//!      (server_config.rs).
//!   5. With replication on, declare the databases on the volume replicated
//!      (replication.rs) and write the Keeper and replica settings. With it
//!      off, declare any replicated database on the volume standalone again.
//!      A table conversion that was stopped halfway is finished once the
//!      server answers (conversion.rs); `/health` is 503 until then.
//!   6. With a bucket set, declare it to the server as a backup disk
//!      (backup.rs).
//!   7. Start the health server (/health, /role), 503 until the server answers.
//!   8. With a restore asked for and not yet done on this volume, run it:
//!      a server of its own that is stopped again (backup.rs).
//!   9. Spawn the upstream entrypoint and supervise it. With a bucket to
//!      back up to, take backups on schedule.

mod backup;
mod client;
mod config;
mod conversion;
mod edge;
mod health_server;
mod keeper;
mod logs;
mod process_manager;
mod replication;
mod server_config;
mod tls;

use anyhow::Result;
use common::init_logging;
use config::{Config, Mode};
use health_server::{AppState, Member};
use replication::{Reconciler, ReplicationState};
use std::os::unix::process::CommandExt;
use std::sync::atomic::{AtomicBool, Ordering};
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

    let run = async {
        match config::mode(std::env::var("CLICKHOUSE_MODE").ok().as_deref())? {
            Mode::Server => run_server(&args).await,
            Mode::Keeper => run_keeper().await,
            Mode::Edge => run_edge().await,
        }
    };
    if let Err(e) = run.await {
        error!(error = %format!("{e:#}"), "refusing to start");
        std::process::exit(1);
    }
    Ok(())
}

async fn run_server(args: &[String]) -> Result<()> {
    let config = Config::from_env()?;

    // One CA for a cluster: the first replica (the one that registers the
    // databases) signs, the others ask it. The token both sides show is made
    // from the secret only the replicas hold.
    let cluster_token = match (&config.tls, &config.replication) {
        (Some(_), Some(replication)) => Some(tls::signing_token(&replication.interserver_password)?),
        _ => None,
    };
    let (first, asks) = match (&config.replication, cluster_token) {
        (Some(replication), Some(token)) if !replication.join_only => (Some(token), None),
        (Some(replication), Some(token)) => (
            None,
            replication.ca_host.clone().map(|host| tls::ClusterCa {
                host,
                port: config.health_port,
                token,
            }),
        ),
        _ => (None, None),
    };
    let mut waits_for_the_first = false;
    let tls_files = match (&config.tls, &asks) {
        (Some(tls), Some(cluster)) => {
            let (files, signed) = tls::ensure_member(&config.data_dir, tls, cluster).await?;
            waits_for_the_first = !signed;
            Some(files)
        }
        (Some(tls), None) => Some(tls::ensure(&config.data_dir, tls)?),
        (None, _) => None,
    };
    // Only the node that registers databases converts them: on a join-only
    // replica a converted database would have nobody to register it.
    match &config.replication {
        Some(replication) if !replication.join_only => {
            replication::convert_offline(&config.data_dir)?;
        }
        Some(_) => {}
        // Replication was on and no longer is: a replicated database cannot
        // load without Keeper, so the volume goes back to standalone.
        None => {
            replication::revert_offline(&config.data_dir)?;
        }
    }
    // After the flags of this start are written or called off: the tables
    // whose conversion is not known to be complete (conversion.rs).
    let unfinished = conversion::prepare(&config.data_dir)?;
    let converting = Arc::new(AtomicBool::new(!unfinished.is_empty()));
    server_config::write(&config, tls_files.as_ref())?;
    backup::write_disks(&config)?;

    let replication_state = config
        .replication
        .as_ref()
        .map(|_| Arc::new(ReplicationState::default()));
    let signer = config.tls.as_ref().zip(first).map(|(tls, token)| {
        Arc::new(tls::Signer::new(&config.data_dir, tls.cert_days, token))
    });
    // `/role` names the first replica, and only while it lags behind no
    // other: the node a revert to standalone keeps (health_server.rs).
    let member = match &config.replication {
        None => Member::Alone,
        Some(replication) if !replication.join_only => Member::First(client::Client::new(
            config.http_port,
            &replication.user,
            &replication.password,
        )),
        Some(_) => Member::Added,
    };
    let state = Arc::new(
        AppState::new(config.http_port, replication_state.clone())
            .with_signer(signer)
            .with_member(member)
            .with_conversion(converting.clone()),
    );
    tokio::spawn(health_server::run_forever(config.health_port, state.clone()));
    if let (true, Some(tls), Some(cluster)) = (waits_for_the_first, &config.tls, asks) {
        tokio::spawn(tls::keep_asking(
            config.data_dir.clone(),
            tls.clone(),
            cluster,
            |files| {
                if let Err(e) = server_config::write_client(files) {
                    error!(error = %format!("{e:#}"), "could not point the client at the cluster's CA");
                }
            },
        ));
    }

    if backup::restore_if_asked(&config, args, &state).await? {
        // The restore ran next to a Keeper of its own, so a table that was
        // replicated where the backup was taken came back replicated.
        replication::revert_offline(&config.data_dir)?;
    }
    if let (Some(replication), Some(replication_state)) = (&config.replication, replication_state) {
        let reconciler = Reconciler::new(replication.clone(), config.http_port, replication_state);
        tokio::spawn(reconciler.run_forever());
    }

    if !unfinished.is_empty() {
        let (user, password) = config::server_credentials(config.replication.as_ref());
        let client = client::Client::new(config.http_port, &user, &password);
        tokio::spawn(conversion::Finisher::new(client, &config.data_dir, unfinished, converting).run());
    }

    if let Some(runner) = backup::Runner::new(&config, state.clone()) {
        tokio::spawn(runner.run_forever());
    }

    let child = process_manager::spawn_server(args, config.replication.is_some())?;
    if let Some(pid) = child.id() {
        state.child_pid.store(pid as i32, Ordering::Relaxed);
    }
    process_manager::supervise(child, Duration::from_secs(config.shutdown_timeout_secs)).await
}

async fn run_keeper() -> Result<()> {
    let config = keeper::KeeperConfig::from_env()?;
    let path = keeper::write(&config, server_config::single_listen_host())?;
    tokio::spawn(health_server::run_forever(
        config.health_port,
        Arc::new(AppState::keeper()),
    ));
    let (program, args) = keeper::command(&path);
    let child = process_manager::spawn_program(&program, &args)?;
    process_manager::supervise(child, Duration::from_secs(config.shutdown_timeout_secs)).await
}

async fn run_edge() -> Result<()> {
    let config = edge::EdgeConfig::from_env()?;
    edge::write(&config)?;
    let (program, args) = edge::command();
    let child = process_manager::spawn_program(&program, &args)?;
    process_manager::supervise(child, Duration::from_secs(30)).await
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
