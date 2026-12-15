//! Wrapper configuration, read once from the environment at boot.
//!
//! A standalone server never needs the ClickHouse password in the wrapper:
//! the upstream entrypoint writes it into `users.d` from
//! `CLICKHOUSE_PASSWORD`, and the health probe uses `/ping`, which takes no
//! credential. The wrapper only refuses to boot when no password would be set
//! at all. With replication on, the wrapper runs queries of its own
//! (replication.rs) and reads the user and password for them.

use anyhow::{bail, Result};
use common::ConfigExt;
use std::path::PathBuf;

/// Levels ClickHouse's logger accepts, lowest detail first.
const LOG_LEVELS: &[&str] = &[
    "none",
    "fatal",
    "critical",
    "error",
    "warning",
    "notice",
    "information",
    "debug",
    "trace",
    "test",
];

pub const DEFAULT_LOG_LEVEL: &str = "information";

/// What this container is: `CLICKHOUSE_MODE`, `server` when unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// The ClickHouse server, standalone or a replica.
    Server,
    /// A ClickHouse Keeper node (keeper.rs).
    Keeper,
    /// HAProxy in front of the replicas (edge.rs).
    Edge,
}

pub fn mode(requested: Option<&str>) -> Result<Mode> {
    match requested.map(|v| v.trim().to_lowercase()).as_deref() {
        None | Some("") | Some("server") => Ok(Mode::Server),
        Some("keeper") => Ok(Mode::Keeper),
        Some("edge") => Ok(Mode::Edge),
        Some(other) => bail!("CLICKHOUSE_MODE must be server, keeper or edge, not {other:?}"),
    }
}

/// A comma-separated list from a variable: trimmed, empties dropped.
pub fn list(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .collect()
}

/// The name this container is reached at on the private network.
pub fn own_host() -> String {
    std::env::var("RAILWAY_PRIVATE_DOMAIN")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "localhost".to_string())
}

#[derive(Debug, Clone)]
pub struct Config {
    /// ClickHouse data directory: the volume mount.
    pub data_dir: PathBuf,
    /// Where the wrapper's server drop-in is written.
    pub config_d: PathBuf,
    pub http_port: u16,
    pub health_port: u16,
    pub log_level: String,
    /// Days the `system.*_log` tables keep their rows; `None` leaves
    /// upstream's retention (log_retention.rs).
    pub log_retention_days: Option<u32>,
    /// `None` when `CLICKHOUSE_TLS_ENABLED=false`.
    pub tls: Option<TlsConfig>,
    /// Seconds ClickHouse gets to stop after SIGTERM before it is killed.
    pub shutdown_timeout_secs: u64,
    /// `Some` when `CLICKHOUSE_REPLICATION_ENABLED=true`.
    pub replication: Option<ReplicationConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationConfig {
    /// Keeper endpoints, `host:port`.
    pub keeper_hosts: Vec<(String, u16)>,
    /// This replica's name in Keeper. The service id, which survives a
    /// rename of the service; the private domain does not.
    pub replica: String,
    /// The host the other replicas fetch parts from.
    pub interserver_host: String,
    pub interserver_password: String,
    /// The secret every replica authenticates to Keeper with. What a replica
    /// creates there is then readable and writable by the replicas alone.
    pub keeper_password: Option<String>,
    /// A replica that only joins databases already registered in Keeper. The
    /// one node without it (the root) registers them.
    pub join_only: bool,
    /// The first replica, which signs the certificates of the others
    /// (tls.rs). Unset, a replica keeps a CA of its own.
    pub ca_host: Option<String>,
    /// `CLICKHOUSE_DB`: created as a replicated database.
    pub database: Option<String>,
    /// Seconds of replication delay above which the node reports unhealthy.
    pub max_delay_secs: u64,
    pub user: String,
    pub password: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    pub cert_days: u32,
    /// Hostnames the server certificate is valid for, in a stable order.
    pub hostnames: Vec<String>,
}

struct Raw {
    password: Option<String>,
    password_file: Option<String>,
    skip_user_setup: Option<String>,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        require_password(&Raw {
            password: std::env::var("CLICKHOUSE_PASSWORD").ok(),
            password_file: std::env::var("CLICKHOUSE_PASSWORD_FILE").ok(),
            skip_user_setup: std::env::var("CLICKHOUSE_SKIP_USER_SETUP").ok(),
        })?;

        let tls = bool::env_bool("CLICKHOUSE_TLS_ENABLED", true).then(|| TlsConfig {
            cert_days: u32::env_parse("SSL_CERT_DAYS", 820).max(1),
            hostnames: certificate_hostnames(
                &[
                    std::env::var("RAILWAY_TCP_PROXY_DOMAIN").ok(),
                    std::env::var("RAILWAY_PUBLIC_DOMAIN").ok(),
                    std::env::var("RAILWAY_PRIVATE_DOMAIN").ok(),
                ]
                .into_iter()
                // The edge's names, so a TLS connection through it matches.
                .chain(
                    list(&String::env_or("CLICKHOUSE_TLS_EXTRA_HOSTNAMES", ""))
                        .into_iter()
                        .map(Some),
                )
                .collect::<Vec<_>>(),
            ),
        });

        let replication = if bool::env_bool("CLICKHOUSE_REPLICATION_ENABLED", false) {
            Some(replication_from_env()?)
        } else {
            None
        };

        Ok(Self {
            data_dir: PathBuf::from(String::env_or("CLICKHOUSE_DATA_DIR", "/var/lib/clickhouse")),
            config_d: PathBuf::from("/etc/clickhouse-server/config.d"),
            http_port: u16::env_parse("CLICKHOUSE_HTTP_PORT", 8123),
            health_port: u16::env_parse("HEALTH_PORT", 8080),
            log_level: log_level(std::env::var("CLICKHOUSE_LOG_LEVEL").ok().as_deref()),
            log_retention_days: crate::log_retention::days(
                std::env::var("CLICKHOUSE_LOG_RETENTION_DAYS").ok().as_deref(),
            )?,
            tls,
            shutdown_timeout_secs: u64::env_parse("CLICKHOUSE_SHUTDOWN_TIMEOUT", 60),
            replication,
        })
    }
}

/// Keeper reads an identity as `user:password` and the server writes it
/// into XML as is, so the secret is kept to characters that mean nothing in
/// either.
fn keeper_password(raw: Option<String>) -> Result<Option<String>> {
    match raw {
        Some(secret) if !secret.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)) => {
            bail!("CLICKHOUSE_KEEPER_PASSWORD may only hold letters, digits, '-', '_' and '.'")
        }
        other => Ok(other),
    }
}

/// The host ends up in a URL.
fn ca_host(raw: Option<String>) -> Result<Option<String>> {
    match raw {
        Some(host) if !is_hostname(&host) => bail!("CLICKHOUSE_CA_HOST must be a hostname"),
        other => Ok(other),
    }
}

fn replication_from_env() -> Result<ReplicationConfig> {
    let keeper_hosts = keeper_hosts(&String::env_or("CLICKHOUSE_KEEPER_HOSTS", ""))?;
    if keeper_hosts.is_empty() {
        bail!("CLICKHOUSE_KEEPER_HOSTS must list the Keeper nodes when replication is on");
    }
    let password = std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();
    if password.is_empty() {
        bail!("CLICKHOUSE_PASSWORD must be set when replication is on");
    }
    let non_empty = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    // Without it any service in the project could fetch table parts from a
    // replica's interserver port.
    let Some(interserver_password) = non_empty("CLICKHOUSE_INTERSERVER_PASSWORD") else {
        bail!("CLICKHOUSE_INTERSERVER_PASSWORD must be set when replication is on");
    };
    Ok(ReplicationConfig {
        keeper_hosts,
        replica: non_empty("RAILWAY_SERVICE_ID").unwrap_or_else(own_host),
        interserver_host: own_host(),
        interserver_password,
        keeper_password: keeper_password(non_empty("CLICKHOUSE_KEEPER_PASSWORD"))?,
        join_only: bool::env_bool("CLICKHOUSE_REPLICA_JOIN_ONLY", false),
        ca_host: ca_host(non_empty("CLICKHOUSE_CA_HOST"))?,
        database: non_empty("CLICKHOUSE_DB"),
        max_delay_secs: u64::env_parse("CLICKHOUSE_MAX_REPLICA_DELAY", 60),
        user: non_empty("CLICKHOUSE_USER").unwrap_or_else(|| "default".to_string()),
        password,
    })
}

/// The user the wrapper queries its own server as: the replication one, or
/// with replication off what the server was started with.
pub fn server_credentials(replication: Option<&ReplicationConfig>) -> (String, String) {
    if let Some(replication) = replication {
        return (replication.user.clone(), replication.password.clone());
    }
    let non_empty = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let password = non_empty("CLICKHOUSE_PASSWORD")
        .or_else(|| {
            let path = non_empty("CLICKHOUSE_PASSWORD_FILE")?;
            Some(std::fs::read_to_string(path).ok()?.trim_end_matches(['\n', '\r']).to_string())
        })
        .unwrap_or_default();
    (non_empty("CLICKHOUSE_USER").unwrap_or_else(|| "default".to_string()), password)
}

/// `host:port,host:port` into pairs; the port defaults to Keeper's 9181.
pub fn keeper_hosts(raw: &str) -> Result<Vec<(String, u16)>> {
    list(raw)
        .into_iter()
        .map(|entry| match entry.rsplit_once(':') {
            Some((host, port)) if is_hostname(host) => match port.parse() {
                Ok(port) => Ok((host.to_string(), port)),
                Err(_) => bail!("bad port in Keeper host {entry:?}"),
            },
            None if is_hostname(&entry) => Ok((entry, 9181)),
            _ => bail!("bad Keeper host {entry:?}"),
        })
        .collect()
}

/// Upstream starts a server whose `default` user has an empty password when
/// none is given (reachable from loopback only). On a platform where the
/// service gets a public TCP proxy with one click, that is one edit away from
/// an open database, so this image refuses to boot instead.
fn require_password(raw: &Raw) -> Result<()> {
    let has_password = raw.password.as_deref().is_some_and(|p| !p.is_empty());
    let has_file = raw
        .password_file
        .as_deref()
        .is_some_and(|path| std::fs::metadata(path).is_ok_and(|m| m.len() > 0));
    // The operator manages users through their own users.d files.
    let manages_users = raw.skip_user_setup.as_deref() == Some("1");
    if has_password || has_file || manages_users {
        return Ok(());
    }
    bail!(
        "CLICKHOUSE_PASSWORD must be set: this image does not start ClickHouse without a password"
    );
}

/// The level written into the logger config: the requested one if ClickHouse
/// knows it, else the default. Never the raw value, which lands in XML.
pub fn log_level(requested: Option<&str>) -> String {
    let wanted = requested.map(|v| v.trim().to_lowercase());
    match wanted.as_deref() {
        Some(level) if LOG_LEVELS.contains(&level) => level.to_string(),
        _ => DEFAULT_LOG_LEVEL.to_string(),
    }
}

/// Hostnames for the certificate: the Railway domains that are set and look
/// like hostnames, then `localhost`. Sorted and deduplicated so the same set
/// of domains always yields the same list (the list decides whether the
/// certificate on the volume is reused).
pub fn certificate_hostnames(domains: &[Option<String>]) -> Vec<String> {
    let mut hosts: Vec<String> = domains
        .iter()
        .flatten()
        .map(|d| d.trim().to_lowercase())
        .filter(|d| is_hostname(d))
        .collect();
    hosts.push("localhost".to_string());
    hosts.sort();
    hosts.dedup();
    hosts
}

pub fn is_hostname(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 253
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
        && !value.starts_with(['.', '-'])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(password: Option<&str>, file: Option<&str>, skip: Option<&str>) -> Raw {
        Raw {
            password: password.map(str::to_string),
            password_file: file.map(str::to_string),
            skip_user_setup: skip.map(str::to_string),
        }
    }

    #[test]
    fn refuses_to_boot_without_a_password() {
        assert!(require_password(&raw(None, None, None)).is_err());
        assert!(require_password(&raw(Some(""), None, None)).is_err());
        assert!(require_password(&raw(None, Some("/nonexistent/password"), None)).is_err());
        assert!(require_password(&raw(None, None, Some("0"))).is_err());
    }

    #[test]
    fn boots_with_a_password_a_password_file_or_operator_managed_users() {
        assert!(require_password(&raw(Some("pw"), None, None)).is_ok());
        assert!(require_password(&raw(None, None, Some("1"))).is_ok());

        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "pw").unwrap();
        let path = file.path().to_str().unwrap();
        assert!(require_password(&raw(None, Some(path), None)).is_ok());

        let empty = tempfile::NamedTempFile::new().unwrap();
        let path = empty.path().to_str().unwrap();
        assert!(require_password(&raw(None, Some(path), None)).is_err());
    }

    #[test]
    fn log_level_falls_back_to_the_default_for_unknown_values() {
        assert_eq!(log_level(None), "information");
        assert_eq!(log_level(Some(" Debug ")), "debug");
        assert_eq!(log_level(Some("verbose")), "information");
        assert_eq!(log_level(Some("</level><x>")), "information");
    }

    #[test]
    fn certificate_hostnames_keep_only_hostnames_in_a_stable_order() {
        let hosts = certificate_hostnames(&[
            Some("Proxy.rlwy.net".to_string()),
            None,
            Some("clickhouse.railway.internal".to_string()),
            Some("bad host,IP:1.2.3.4".to_string()),
            Some("".to_string()),
        ]);
        assert_eq!(
            hosts,
            vec!["clickhouse.railway.internal", "localhost", "proxy.rlwy.net"]
        );
        assert_eq!(certificate_hostnames(&[]), vec!["localhost"]);
    }

    #[test]
    fn the_mode_defaults_to_server_and_rejects_unknown_values() {
        assert_eq!(mode(None).unwrap(), Mode::Server);
        assert_eq!(mode(Some("Keeper")).unwrap(), Mode::Keeper);
        assert_eq!(mode(Some("edge")).unwrap(), Mode::Edge);
        assert!(mode(Some("proxy")).is_err());
    }

    #[test]
    fn keeper_hosts_take_an_optional_port() {
        assert_eq!(
            keeper_hosts("k1.railway.internal:9181, k2.railway.internal").unwrap(),
            vec![
                ("k1.railway.internal".to_string(), 9181),
                ("k2.railway.internal".to_string(), 9181)
            ]
        );
        assert!(keeper_hosts("k1:port").is_err());
        assert!(keeper_hosts("<k1>").is_err());
        assert!(keeper_hosts("").unwrap().is_empty());
    }
}
