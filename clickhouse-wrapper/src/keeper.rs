//! Keeper mode (`CLICKHOUSE_MODE=keeper`): one node of the ClickHouse Keeper
//! ensemble the replicas coordinate through.
//!
//! The same image runs it: `clickhouse-keeper` is the server binary under
//! another name. The wrapper writes the Keeper configuration, starts it as the
//! `clickhouse` user and supervises it like the server.
//!
//! Everything Keeper keeps goes under `coordination/` on the volume. The logs
//! and the snapshots are placed by name; `storage_path` and `path` name the
//! same directory for whatever else a release puts on disk, which otherwise
//! goes to `/var/lib/clickhouse-keeper`, a path the `clickhouse` user cannot
//! create: before 25 a RocksDB directory made at every start (`storage_path`),
//! before 24.8 the processed copy of the configuration (`path`).
//!
//! Membership is fixed by `KEEPER_RAFT_HOSTS`, the same comma-separated list
//! of hostnames on every node. A node's Raft id is its position in that list,
//! so the list must not be reordered once the ensemble has started.

use crate::config::{self, is_hostname};
use anyhow::{bail, Context, Result};
use common::ConfigExt;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const CLIENT_PORT: u16 = 9181;
pub const RAFT_PORT: u16 = 9234;
/// The commands Keeper answers on its client port with no session, which is
/// with no authentication. Upstream's default list also takes a snapshot,
/// moves the leader and resets statistics for whoever asks; the health
/// check needs `mntr` and nothing else.
const FOUR_LETTER_WORDS: &str = "mntr,ruok";

#[derive(Debug, Clone)]
pub struct KeeperConfig {
    pub data_dir: PathBuf,
    pub members: Vec<String>,
    pub server_id: usize,
    pub log_level: String,
    pub health_port: u16,
    pub shutdown_timeout_secs: u64,
}

impl KeeperConfig {
    pub fn from_env() -> Result<Self> {
        let members = config::list(&String::env_or("KEEPER_RAFT_HOSTS", ""));
        let server_id = server_id(&members, &config::own_host())?;
        Ok(Self {
            data_dir: PathBuf::from(String::env_or("CLICKHOUSE_DATA_DIR", "/var/lib/clickhouse")),
            members,
            server_id,
            log_level: config::log_level(std::env::var("CLICKHOUSE_LOG_LEVEL").ok().as_deref()),
            health_port: u16::env_parse("HEALTH_PORT", 8080),
            shutdown_timeout_secs: u64::env_parse("CLICKHOUSE_SHUTDOWN_TIMEOUT", 60),
        })
    }

    pub fn config_path(&self) -> PathBuf {
        self.data_dir.join("railway-keeper.xml")
    }
}

/// This node's Raft id: its 1-based position among the members.
pub fn server_id(members: &[String], own_host: &str) -> Result<usize> {
    if members.is_empty() {
        bail!("KEEPER_RAFT_HOSTS must list the Keeper nodes");
    }
    if let Some(bad) = members.iter().find(|m| !is_hostname(m)) {
        bail!("bad Keeper host {bad:?} in KEEPER_RAFT_HOSTS");
    }
    match members.iter().position(|m| m.eq_ignore_ascii_case(own_host)) {
        Some(index) => Ok(index + 1),
        None => bail!("this node ({own_host}) is not in KEEPER_RAFT_HOSTS"),
    }
}

pub fn render(config: &KeeperConfig, listen_host: Option<&str>) -> String {
    let coordination = config.data_dir.join("coordination");
    let mut xml = format!(
        "<clickhouse>\n\
         \x20   <logger>\n\
         \x20       <level>{level}</level>\n\
         \x20       <console>1</console>\n\
         \x20       <formatting>\n\
         \x20           <type>json</type>\n\
         \x20       </formatting>\n\
         \x20   </logger>\n\
         \x20   <listen_host>{listen}</listen_host>\n\
         \x20   <path>{storage}</path>\n\
         \x20   <keeper_server>\n\
         \x20       <tcp_port>{CLIENT_PORT}</tcp_port>\n\
         \x20       <server_id>{id}</server_id>\n\
         \x20       <four_letter_word_white_list>{FOUR_LETTER_WORDS}</four_letter_word_white_list>\n\
         \x20       <storage_path>{storage}</storage_path>\n\
         \x20       <log_storage_path>{logs}</log_storage_path>\n\
         \x20       <snapshot_storage_path>{snapshots}</snapshot_storage_path>\n\
         \x20       <raft_configuration>\n",
        level = config.log_level,
        listen = listen_host.unwrap_or("::"),
        id = config.server_id,
        storage = coordination.display(),
        logs = coordination.join("logs").display(),
        snapshots = coordination.join("snapshots").display(),
    );
    for (index, host) in config.members.iter().enumerate() {
        xml.push_str(&format!(
            "            <server><id>{}</id><hostname>{host}</hostname><port>{RAFT_PORT}</port></server>\n",
            index + 1
        ));
    }
    xml.push_str(
        "        </raft_configuration>\n\
         \x20   </keeper_server>\n\
         </clickhouse>\n",
    );
    xml
}

pub fn write(config: &KeeperConfig, listen_host: Option<&str>) -> Result<PathBuf> {
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("failed to create {}", config.data_dir.display()))?;
    let path = config.config_path();
    std::fs::write(&path, render(config, listen_host))
        .with_context(|| format!("failed to write {}", path.display()))?;
    // Keeper runs as `clickhouse` and writes under the volume, which is
    // mounted owned by root.
    crate::tls::hand_to_server_user(&config.data_dir, &[&path])?;
    Ok(path)
}

/// Whether a `mntr` answer comes from a node that is part of a working
/// ensemble: it has a leader, or is one.
pub fn is_serving(mntr: &str) -> bool {
    mntr.lines().any(|line| {
        let mut fields = line.split_whitespace();
        fields.next() == Some("zk_server_state")
            && matches!(fields.next(), Some("leader" | "follower" | "standalone" | "observer"))
    })
}

async fn mntr(host: &str, port: u16) -> Option<String> {
    let answer = async {
        let mut stream = tokio::net::TcpStream::connect((host, port)).await?;
        stream.write_all(b"mntr").await?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await?;
        std::io::Result::Ok(answer)
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), answer).await.ok()?.ok()
}

/// Ask the local Keeper for `mntr` over its client port.
pub async fn probe() -> std::result::Result<(), &'static str> {
    match mntr("127.0.0.1", CLIENT_PORT).await {
        Some(answer) if is_serving(&answer) => Ok(()),
        Some(_) => Err("keeper has no leader"),
        None => Err("keeper not answering"),
    }
}

/// Whether a server can start against a node that answered `mntr` this way.
/// A node that answers something else (an ensemble that does not allow the
/// command) cannot be judged from here: the server is left to find out.
fn lets_a_server_start(mntr: &str) -> bool {
    is_serving(mntr) || !(mntr.trim().is_empty() || mntr.contains("not currently serving"))
}

/// Wait until one of the Keeper nodes is part of a working ensemble.
///
/// A replica keeps its users and roles in Keeper (access.rs), and the server
/// does not start without them: it exits. Nodes of a new cluster all start at
/// once, and the server would lose that race on every first deploy. A stop
/// asked for while waiting ends the container.
pub async fn wait_until_serving(hosts: &[(String, u16)]) -> anyhow::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;
    for attempt in 0u64.. {
        for (host, port) in hosts {
            if mntr(host, *port).await.is_some_and(|answer| lets_a_server_start(&answer)) {
                return Ok(());
            }
        }
        if attempt % 30 == 5 {
            tracing::warn!("no Keeper node is serving yet: the server starts once one is");
        }
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
            _ = sigterm.recv() => std::process::exit(0),
            _ = sigint.recv() => std::process::exit(0),
        }
    }
    Ok(())
}

/// The command that starts Keeper as the `clickhouse` user.
pub fn command(config_path: &Path) -> (String, Vec<String>) {
    (
        "clickhouse".to_string(),
        vec![
            "su".to_string(),
            "clickhouse:clickhouse".to_string(),
            "clickhouse-keeper".to_string(),
            format!("--config-file={}", config_path.display()),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members() -> Vec<String> {
        ["k1.railway.internal", "k2.railway.internal", "k3.railway.internal"]
            .map(String::from)
            .to_vec()
    }

    #[test]
    fn the_raft_id_is_the_position_in_the_member_list() {
        assert_eq!(server_id(&members(), "k1.railway.internal").unwrap(), 1);
        assert_eq!(server_id(&members(), "K3.railway.internal").unwrap(), 3);
        assert!(server_id(&members(), "k9.railway.internal").is_err());
        assert!(server_id(&[], "k1.railway.internal").is_err());
        assert!(server_id(&["<x>".to_string()], "<x>").is_err());
    }

    #[test]
    fn the_config_lists_every_member_with_its_id() {
        let config = KeeperConfig {
            data_dir: PathBuf::from("/var/lib/clickhouse"),
            members: members(),
            server_id: 2,
            log_level: "information".into(),
            health_port: 8080,
            shutdown_timeout_secs: 60,
        };
        let xml = render(&config, Some("::"));
        assert!(xml.contains("<server_id>2</server_id>"));
        assert!(xml.contains("<tcp_port>9181</tcp_port>"));
        assert!(xml.contains("<four_letter_word_white_list>mntr,ruok</four_letter_word_white_list>"));
        assert!(xml.contains(
            "<server><id>3</id><hostname>k3.railway.internal</hostname><port>9234</port></server>"
        ));
        assert!(xml.contains("<storage_path>/var/lib/clickhouse/coordination</storage_path>"));
        assert!(xml.contains("    <path>/var/lib/clickhouse/coordination</path>\n    <keeper_server>"));
        assert!(xml.contains("<log_storage_path>/var/lib/clickhouse/coordination/logs</log_storage_path>"));
    }

    #[test]
    fn a_node_serves_only_with_a_leader() {
        assert!(is_serving("zk_version\tv26.8\nzk_server_state\tfollower\n"));
        assert!(is_serving("zk_server_state\tleader\nzk_followers\t2\n"));
        assert!(!is_serving("This instance is not currently serving requests"));
        assert!(!is_serving(""));
    }

    #[test]
    fn a_server_waits_for_a_node_that_is_starting_or_has_no_leader() {
        assert!(lets_a_server_start("zk_version\tv26.8\nzk_server_state\tfollower\n"));
        assert!(!lets_a_server_start(""));
        assert!(!lets_a_server_start("This instance is not currently serving requests"));
        // An ensemble that does not allow `mntr`: not ours to judge.
        assert!(lets_a_server_start("mntr is not executed because it is not in the whitelist.\n"));
    }
}
