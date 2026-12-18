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
//!      Before 25.8 the server does not register a database in Keeper
//!      itself: the wrapper does, and starts the server a second time
//!      (registration.rs, host_name.rs).
//!      A table conversion that was stopped halfway is finished once the
//!      server answers (conversion.rs); `/health` is 503 until then.
//!   6. Start the health server (/health, /role), 503 until the server answers.
//!   7. Spawn the upstream entrypoint and supervise it.

mod access;
mod client;
mod config;
mod conversion;
mod edge;
mod health_server;
mod host_name;
mod in_place;
mod keeper;
mod log_retention;
mod logs;
mod process_manager;
mod registration;
mod replication;
mod server_config;
mod tls;

use anyhow::Result;
use common::init_logging;
use config::{Config, Mode};
use health_server::{AppState, Member};
use replication::{ByHand, InPlace, Reconciler, ReplicationState};
use std::os::unix::process::CommandExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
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
    let release = server_config::server_release();
    let registers_itself = registration::by_the_server(release);
    // Only the node that registers databases converts them: on a join-only
    // replica a converted database would have nobody to register it.
    match &config.replication {
        Some(replication) if !replication.join_only => {
            let declared = replication::convert_offline(
                &config.data_dir,
                replication::TableConversion::for_release(release),
            )?;
            if !declared.is_empty() && !registers_itself {
                registration::mark_pending(&config.data_dir)?;
            }
        }
        Some(_) => {}
        // Replication was on and no longer is: a replicated database cannot
        // load without Keeper, so the volume goes back to standalone.
        None => {
            replication::revert_offline(&config.data_dir)?;
            access::forget_moved(&config.data_dir)?;
            access::restore_offline(&config.data_dir)?;
            registration::clear_pending(&config.data_dir)?;
        }
    }
    if let (Some(replication), true) = (&config.replication, host_name::is_recorded(release)) {
        // Without it the databases of this replica are read-only after the
        // next deploy (25.8 excepted); before 25.8 the wrapper then refuses to
        // register or create one.
        if let Err(e) = host_name::ensure(&replication.interserver_host) {
            error!(error = %format!("{e:#}"), "cannot give the server a name that outlives the container");
        }
    }
    // After the flags of this start are written or called off: the tables
    // whose conversion is not known to be complete (conversion.rs).
    let unfinished = conversion::prepare(&config.data_dir)?;
    let converting = Arc::new(AtomicBool::new(!unfinished.is_empty()));
    server_config::write(&config, tls_files.as_ref(), release)?;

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
            {
                let config_d = config.config_d.clone();
                move |files| {
                    if let Err(e) = server_config::write_client(files) {
                        error!(error = %format!("{e:#}"), "could not point the client at the cluster's CA");
                    }
                    if let Err(e) = server_config::reread_certificate(&config_d, release) {
                        error!(error = %format!("{e:#}"), "the server may still serve its old certificate");
                    }
                }
            },
        ));
    }

    let restart = Arc::new(Notify::new());
    if let (Some(replication), Some(replication_state)) = (&config.replication, &replication_state) {
        // Before anything that queries the server: it starts only once
        // Keeper serves, however long that takes (keeper.rs).
        keeper::wait_until_serving(&replication.keeper_hosts).await?;
        let by_hand = (!registers_itself).then(|| ByHand {
            data_dir: config.data_dir.clone(),
            converting: converting.clone(),
            restart: restart.clone(),
            moves_access: !access::moved_by_statement(release),
        });
        let in_place = registers_itself.then(|| InPlace {
            data_dir: config.data_dir.clone(),
            converting: converting.clone(),
        });
        let reconciler = Reconciler::new(
            replication.clone(),
            config.http_port,
            replication_state.clone(),
            by_hand,
            in_place,
            config.data_dir.clone(),
        );
        tokio::spawn(reconciler.run_forever());
        let client = client::Client::new(config.http_port, &replication.user, &replication.password);
        tokio::spawn(
            access::Keeper::new(client, &config.data_dir, access::moved_by_statement(release)).run_forever(),
        );
    }

    if !unfinished.is_empty() {
        let (user, password) = config::server_credentials(config.replication.as_ref());
        let client = client::Client::new(config.http_port, &user, &password);
        tokio::spawn(conversion::Finisher::new(client, &config.data_dir, unfinished, converting).run());
    }

    let mut signals = process_manager::Signals::new()?;
    loop {
        if config.replication.is_some() {
            // What the start before this one wrote to Keeper by hand.
            access::drop_moved(&config.data_dir)?;
        }
        let child = process_manager::spawn_server(args, config.replication.is_some())?;
        if let Some(pid) = child.id() {
            state.child_pid.store(pid as i32, Ordering::Relaxed);
        }
        if let Some(replication_state) = &replication_state {
            replication_state.restarting.store(false, Ordering::Relaxed);
        }
        // Returns only when the wrapper itself asked for another start.
        process_manager::supervise_until(
            child,
            Duration::from_secs(config.shutdown_timeout_secs),
            &mut signals,
            &restart,
        )
        .await?;
        server_config::write(&config, tls_files.as_ref(), release)?;
    }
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
