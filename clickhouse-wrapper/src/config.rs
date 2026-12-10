//! Wrapper configuration, read once from the environment at boot.
//!
//! A standalone server never needs the ClickHouse password in the wrapper:
//! the upstream entrypoint writes it into `users.d` from
//! `CLICKHOUSE_PASSWORD`, and the health probe uses `/ping`, which takes no
//! credential. The wrapper only refuses to boot when no password would be set
//! at all. With replication on, the wrapper runs queries of its own
//! (replication.rs) and reads the user and password for them.

use anyhow::{bail, Context, Result};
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
    /// `None` when `CLICKHOUSE_TLS_ENABLED=false`.
    pub tls: Option<TlsConfig>,
    /// Seconds ClickHouse gets to stop after SIGTERM before it is killed.
    pub shutdown_timeout_secs: u64,
    /// `Some` when `CLICKHOUSE_REPLICATION_ENABLED=true`.
    pub replication: Option<ReplicationConfig>,
    /// `Some` when `CLICKHOUSE_BACKUP_BUCKET` is set (backup.rs).
    pub backup: Option<BackupConfig>,
    /// `Some` when `CLICKHOUSE_RESTORE_FROM_BUCKET` is set (backup.rs).
    pub restore: Option<RestoreConfig>,
}

/// A folder in an S3 bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Location {
    /// `https://host`, no trailing slash.
    pub endpoint: String,
    pub bucket: String,
    pub key: String,
    pub secret: String,
    /// Folder inside the bucket, no slash at either end.
    pub path: String,
}

impl S3Location {
    /// Path-style URL of the folder, with the trailing slash a disk needs.
    pub fn url(&self) -> String {
        format!("{}/{}/{}/", self.endpoint, self.bucket, self.path)
    }
}

/// The user the wrapper runs its backup and restore queries as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credentials {
    pub user: String,
    pub password: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupConfig {
    pub location: S3Location,
    /// Seconds between full backups.
    pub full_every: u64,
    /// Seconds between incremental backups; `None` takes full backups only.
    pub incremental_every: Option<u64>,
    /// Seconds a restore can go back; `None` keeps every backup.
    pub retention: Option<u64>,
    pub credentials: Credentials,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreConfig {
    pub location: S3Location,
    pub target: RestoreTarget,
    pub credentials: Credentials,
}

/// Which backup a restore reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreTarget {
    /// One by name, as the source logged it: `<chain>/<backup>`.
    Backup(String),
    /// The newest one taken at or before a moment. `stamp` is that moment
    /// written the way backups are named.
    Time { asked: String, stamp: String },
}

impl RestoreTarget {
    /// What the service was asked for, as the variable gave it. The marker
    /// on the volume records it.
    pub fn asked(&self) -> &str {
        match self {
            Self::Backup(name) => name,
            Self::Time { asked, .. } => asked,
        }
    }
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

        let get = |name: &str| std::env::var(name).ok();
        let restore = restore_from(&get)?;
        let backup = match backup_from(&get) {
            Ok(backup) => backup,
            // A database that will not start because its backups are
            // misconfigured is worse than one that runs without them.
            Err(e) => {
                tracing::error!(error = %format!("{e:#}"), "backups are off: bad configuration");
                None
            }
        };
        let (backup, restore, refused) = on_a_replica(replication.as_ref(), backup, restore);
        for reason in refused {
            tracing::warn!("{reason}");
        }

        Ok(Self {
            data_dir: PathBuf::from(String::env_or("CLICKHOUSE_DATA_DIR", "/var/lib/clickhouse")),
            config_d: PathBuf::from("/etc/clickhouse-server/config.d"),
            http_port: u16::env_parse("CLICKHOUSE_HTTP_PORT", 8123),
            health_port: u16::env_parse("HEALTH_PORT", 8080),
            log_level: log_level(std::env::var("CLICKHOUSE_LOG_LEVEL").ok().as_deref()),
            tls,
            shutdown_timeout_secs: u64::env_parse("CLICKHOUSE_SHUTDOWN_TIMEOUT", 60),
            replication,
            backup,
            restore,
        })
    }
}

/// What a replica keeps of the backup and restore settings, and why it
/// dropped the rest.
///
/// One replica holds all the data, so one backs up for the cluster: the first
/// one, which is also the service the bucket variables are set on. A restore
/// is for a standalone service; a restored one that later becomes a cluster
/// still carries its restore variables, and must ignore them.
pub fn on_a_replica(
    replication: Option<&ReplicationConfig>,
    backup: Option<BackupConfig>,
    restore: Option<RestoreConfig>,
) -> (
    Option<BackupConfig>,
    Option<RestoreConfig>,
    Vec<&'static str>,
) {
    let Some(replication) = replication else {
        return (backup, restore, Vec::new());
    };
    let mut refused = Vec::new();
    if restore.is_some() {
        refused.push("a restore is for a standalone service: none is run with replication on");
    }
    let backup = match backup {
        Some(_) if replication.join_only => {
            refused.push("backups are taken by the first replica: this one takes none");
            None
        }
        backup => backup,
    };
    (backup, None, refused)
}

/// `CLICKHOUSE_BACKUP_*`. `None` when no bucket is set.
pub fn backup_from(get: &impl Fn(&str) -> Option<String>) -> Result<Option<BackupConfig>> {
    let Some(location) = s3_location(get, "CLICKHOUSE_BACKUP_")? else {
        return Ok(None);
    };
    let full_every = match get("CLICKHOUSE_BACKUP_FULL_EVERY") {
        Some(raw) => match duration_secs(&raw)? {
            Some(secs) => secs,
            None => bail!("CLICKHOUSE_BACKUP_FULL_EVERY cannot be off"),
        },
        None => 24 * 3600,
    };
    let incremental_every = match get("CLICKHOUSE_BACKUP_INCREMENTAL_EVERY") {
        Some(raw) => duration_secs(&raw)?,
        None => Some(3600),
    };
    let retention = match get("CLICKHOUSE_BACKUP_RETENTION") {
        Some(raw) => duration_secs(&raw)?,
        None => Some(7 * 24 * 3600),
    };
    Ok(Some(BackupConfig {
        location,
        full_every,
        // An incremental that is not more frequent than the full is never due.
        incremental_every: incremental_every.filter(|every| *every < full_every),
        retention,
        credentials: credentials(get)?,
    }))
}

/// `CLICKHOUSE_RESTORE_FROM_*` and `CLICKHOUSE_RESTORE_BACKUP`. `None` when
/// no bucket is set.
pub fn restore_from(get: &impl Fn(&str) -> Option<String>) -> Result<Option<RestoreConfig>> {
    let Some(location) = s3_location(get, "CLICKHOUSE_RESTORE_FROM_")? else {
        return Ok(None);
    };
    let value = |name: &str| {
        get(name)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    // A name wins over a moment: it says exactly which backup.
    let target = match (
        value("CLICKHOUSE_RESTORE_BACKUP"),
        value("CLICKHOUSE_RECOVERY_TARGET_TIME"),
    ) {
        (Some(backup), _) => {
            let backup = backup.trim_matches('/');
            if !is_bucket_path(backup) {
                bail!("CLICKHOUSE_RESTORE_BACKUP must name the backup to restore, as <chain>/<backup>");
            }
            RestoreTarget::Backup(backup.to_string())
        }
        (None, Some(asked)) => RestoreTarget::Time {
            stamp: target_stamp(&asked)?,
            asked,
        },
        (None, None) => bail!(
            "CLICKHOUSE_RESTORE_BACKUP must name the backup to restore, as <chain>/<backup>, \
             or CLICKHOUSE_RECOVERY_TARGET_TIME the moment to restore to"
        ),
    };
    Ok(Some(RestoreConfig {
        location,
        target,
        credentials: credentials(get)?,
    }))
}

/// `2026-12-08T01:30:00.000Z` as `20261208T013000Z`, the way backups are
/// named. The moment must be in UTC (`Z`, `+00:00` or `+00`); a fraction of a
/// second is dropped.
pub fn target_stamp(raw: &str) -> Result<String> {
    const SHAPE: &str = "CLICKHOUSE_RECOVERY_TARGET_TIME must be a UTC moment like 2026-12-08T01:30:00Z";
    let moment = ["Z", "+00:00", "+00"]
        .iter()
        .find_map(|zone| raw.trim().strip_suffix(zone))
        .with_context(|| SHAPE)?;
    let moment = moment.split_once('.').map_or(moment, |(whole, fraction)| {
        if fraction.bytes().all(|b| b.is_ascii_digit()) {
            whole
        } else {
            moment
        }
    });
    let bytes = moment.as_bytes();
    let shaped = bytes.len() == 19
        && bytes.iter().enumerate().all(|(i, b)| match i {
            4 | 7 => *b == b'-',
            10 => *b == b'T' || *b == b' ',
            13 | 16 => *b == b':',
            _ => b.is_ascii_digit(),
        });
    if !shaped {
        bail!(SHAPE);
    }
    let number = |from: usize, to: usize| moment[from..to].parse::<u32>().unwrap_or(u32::MAX);
    let in_range = (1..=12).contains(&number(5, 7))
        && (1..=31).contains(&number(8, 10))
        && number(11, 13) < 24
        && number(14, 16) < 60
        && number(17, 19) < 60;
    if !in_range {
        bail!(SHAPE);
    }
    Ok(format!(
        "{}{}{}T{}{}{}Z",
        &moment[0..4],
        &moment[5..7],
        &moment[8..10],
        &moment[11..13],
        &moment[14..16],
        &moment[17..19]
    ))
}

fn credentials(get: &impl Fn(&str) -> Option<String>) -> Result<Credentials> {
    let Some(password) = get("CLICKHOUSE_PASSWORD").filter(|p| !p.is_empty()) else {
        bail!("CLICKHOUSE_PASSWORD must be set for backup and restore");
    };
    Ok(Credentials {
        user: get("CLICKHOUSE_USER")
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| "default".to_string()),
        password,
    })
}

/// The bucket variables under a prefix (`BUCKET`, `KEY`, `SECRET`,
/// `ENDPOINT`, `PATH`). `None` when `BUCKET` is unset or empty; an error when
/// it is set and another one is missing or malformed. `REGION` is not read:
/// the server signs requests without one.
pub fn s3_location(
    get: &impl Fn(&str) -> Option<String>,
    prefix: &str,
) -> Result<Option<S3Location>> {
    let value = |suffix: &str| {
        get(&format!("{prefix}{suffix}"))
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let Some(bucket) = value("BUCKET") else {
        return Ok(None);
    };
    if !is_hostname(&bucket) {
        bail!("{prefix}BUCKET is not a bucket name");
    }
    let (Some(key), Some(secret)) = (value("KEY"), value("SECRET")) else {
        bail!("{prefix}KEY and {prefix}SECRET must be set with {prefix}BUCKET");
    };
    let Some(endpoint) = value("ENDPOINT") else {
        bail!("{prefix}ENDPOINT must be set with {prefix}BUCKET");
    };
    let endpoint = endpoint.trim_end_matches('/').to_string();
    let host = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"));
    let is_host = |h: &str| match h.rsplit_once(':') {
        Some((name, port)) => is_hostname(name) && port.parse::<u16>().is_ok(),
        None => is_hostname(h),
    };
    if !host.is_some_and(is_host) {
        bail!("{prefix}ENDPOINT must be http(s)://host, with no path");
    }
    let path = value("PATH").unwrap_or_else(|| "clickhouse".to_string());
    let path = path.trim_matches('/').to_string();
    if !is_bucket_path(&path) {
        bail!("{prefix}PATH must be a folder name made of letters, digits, '.', '_', '-' and '/'");
    }
    Ok(Some(S3Location {
        endpoint,
        bucket,
        key,
        secret,
        path,
    }))
}

/// A key prefix the wrapper will put in a URL and in a query: segments of
/// letters, digits, `.`, `_` and `-`, none of them `.` or `..`.
pub fn is_bucket_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 512
        && path.split('/').all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        })
}

/// `30s`, `15m`, `6h`, `7d`, or a bare number of seconds. `None` for `0` and
/// `off`.
pub fn duration_secs(raw: &str) -> Result<Option<u64>> {
    let raw = raw.trim().to_lowercase();
    if raw == "off" {
        return Ok(None);
    }
    let (digits, unit) = match raw.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((at, _)) => raw.split_at(at),
        None => (raw.as_str(), "s"),
    };
    let scale = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => bail!("bad duration {raw:?}: use a number followed by s, m, h or d"),
    };
    let Ok(count) = digits.parse::<u64>() else {
        bail!("bad duration {raw:?}: use a number followed by s, m, h or d");
    };
    Ok(count.checked_mul(scale).filter(|secs| *secs > 0))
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

    fn env<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            pairs
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_string())
        }
    }

    const BUCKET: &[(&str, &str)] = &[
        ("CLICKHOUSE_PASSWORD", "pw"),
        ("CLICKHOUSE_BACKUP_BUCKET", "my-bucket-abc123"),
        ("CLICKHOUSE_BACKUP_KEY", "key"),
        ("CLICKHOUSE_BACKUP_SECRET", "secret"),
        ("CLICKHOUSE_BACKUP_ENDPOINT", "https://t3.storageapi.dev/"),
    ];

    #[test]
    fn no_bucket_means_no_backup_and_no_restore() {
        let get = env(&[
            ("CLICKHOUSE_PASSWORD", "pw"),
            ("CLICKHOUSE_BACKUP_BUCKET", " "),
        ]);
        assert_eq!(backup_from(&get).unwrap(), None);
        assert_eq!(restore_from(&get).unwrap(), None);
    }

    #[test]
    fn a_bucket_gives_a_daily_full_and_an_hourly_incremental() {
        let backup = backup_from(&env(BUCKET)).unwrap().unwrap();
        assert_eq!(
            backup.location.url(),
            "https://t3.storageapi.dev/my-bucket-abc123/clickhouse/"
        );
        assert_eq!(backup.full_every, 86400);
        assert_eq!(backup.incremental_every, Some(3600));
        assert_eq!(backup.retention, Some(7 * 86400));
        assert_eq!(backup.credentials.user, "default");
    }

    #[test]
    fn the_schedule_and_the_folder_can_be_set() {
        let mut pairs = BUCKET.to_vec();
        pairs.extend([
            ("CLICKHOUSE_BACKUP_PATH", "/prod/ch/"),
            ("CLICKHOUSE_BACKUP_FULL_EVERY", "7d"),
            ("CLICKHOUSE_BACKUP_INCREMENTAL_EVERY", "off"),
            ("CLICKHOUSE_BACKUP_RETENTION", "30d"),
            ("CLICKHOUSE_USER", "admin"),
        ]);
        let backup = backup_from(&env(&pairs)).unwrap().unwrap();
        assert_eq!(backup.location.path, "prod/ch");
        assert_eq!(backup.full_every, 7 * 86400);
        assert_eq!(backup.incremental_every, None);
        assert_eq!(backup.retention, Some(30 * 86400));
        assert_eq!(backup.credentials.user, "admin");
    }

    #[test]
    fn retention_can_be_turned_off() {
        let mut pairs = BUCKET.to_vec();
        pairs.push(("CLICKHOUSE_BACKUP_RETENTION", "off"));
        assert_eq!(backup_from(&env(&pairs)).unwrap().unwrap().retention, None);
    }

    #[test]
    fn an_incremental_no_more_frequent_than_the_full_is_dropped() {
        let mut pairs = BUCKET.to_vec();
        pairs.extend([
            ("CLICKHOUSE_BACKUP_FULL_EVERY", "1h"),
            ("CLICKHOUSE_BACKUP_INCREMENTAL_EVERY", "1h"),
        ]);
        let backup = backup_from(&env(&pairs)).unwrap().unwrap();
        assert_eq!(backup.incremental_every, None);
    }

    #[test]
    fn a_bucket_with_a_missing_or_malformed_part_is_an_error() {
        for (name, value) in [
            ("CLICKHOUSE_BACKUP_KEY", ""),
            ("CLICKHOUSE_BACKUP_SECRET", ""),
            ("CLICKHOUSE_BACKUP_ENDPOINT", ""),
            ("CLICKHOUSE_BACKUP_ENDPOINT", "t3.storageapi.dev"),
            (
                "CLICKHOUSE_BACKUP_ENDPOINT",
                "https://t3.storageapi.dev/bucket",
            ),
            ("CLICKHOUSE_BACKUP_BUCKET", "a/b"),
            ("CLICKHOUSE_BACKUP_PATH", "a/../b"),
            ("CLICKHOUSE_BACKUP_PATH", "a'b"),
            ("CLICKHOUSE_BACKUP_FULL_EVERY", "off"),
            ("CLICKHOUSE_BACKUP_FULL_EVERY", "soon"),
            ("CLICKHOUSE_BACKUP_RETENTION", "a week"),
            ("CLICKHOUSE_PASSWORD", ""),
        ] {
            let mut pairs: Vec<_> = BUCKET.iter().filter(|(k, _)| *k != name).copied().collect();
            pairs.push((name, value));
            assert!(backup_from(&env(&pairs)).is_err(), "{name}={value:?}");
        }
    }

    #[test]
    fn an_endpoint_may_carry_a_port() {
        let mut pairs: Vec<_> = BUCKET
            .iter()
            .filter(|(k, _)| *k != "CLICKHOUSE_BACKUP_ENDPOINT")
            .copied()
            .collect();
        pairs.push(("CLICKHOUSE_BACKUP_ENDPOINT", "http://minio:9000"));
        let backup = backup_from(&env(&pairs)).unwrap().unwrap();
        assert_eq!(
            backup.location.url(),
            "http://minio:9000/my-bucket-abc123/clickhouse/"
        );
    }

    #[test]
    fn a_restore_needs_the_name_of_a_backup() {
        let source = [
            ("CLICKHOUSE_PASSWORD", "pw"),
            ("CLICKHOUSE_RESTORE_FROM_BUCKET", "my-bucket-abc123"),
            ("CLICKHOUSE_RESTORE_FROM_KEY", "key"),
            ("CLICKHOUSE_RESTORE_FROM_SECRET", "secret"),
            (
                "CLICKHOUSE_RESTORE_FROM_ENDPOINT",
                "https://t3.storageapi.dev",
            ),
        ];
        assert!(restore_from(&env(&source)).is_err());

        let mut pairs = source.to_vec();
        pairs.push((
            "CLICKHOUSE_RESTORE_BACKUP",
            "/20261207T233000Z/incr-20261208T003000Z",
        ));
        let restore = restore_from(&env(&pairs)).unwrap().unwrap();
        assert_eq!(
            restore.target,
            RestoreTarget::Backup("20261207T233000Z/incr-20261208T003000Z".into())
        );
        // With a moment too, the name still decides.
        pairs.push(("CLICKHOUSE_RECOVERY_TARGET_TIME", "2026-12-08T01:30:00Z"));
        let restore = restore_from(&env(&pairs)).unwrap().unwrap();
        assert_eq!(restore.target.asked(), "20261207T233000Z/incr-20261208T003000Z");

        for bad in ["a') TO x --", "../other", "a//b"] {
            let mut pairs = source.to_vec();
            pairs.push(("CLICKHOUSE_RESTORE_BACKUP", bad));
            assert!(restore_from(&env(&pairs)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_restore_takes_a_moment_instead_of_a_name() {
        let mut pairs = vec![
            ("CLICKHOUSE_PASSWORD", "pw"),
            ("CLICKHOUSE_RESTORE_FROM_BUCKET", "my-bucket-abc123"),
            ("CLICKHOUSE_RESTORE_FROM_KEY", "key"),
            ("CLICKHOUSE_RESTORE_FROM_SECRET", "secret"),
            ("CLICKHOUSE_RESTORE_FROM_ENDPOINT", "https://t3.storageapi.dev"),
            // The platform mirrors the source's variables; the region is not read.
            ("CLICKHOUSE_RESTORE_FROM_REGION", "auto"),
            ("CLICKHOUSE_RECOVERY_TARGET_TIME", " 2026-12-08T01:30:00.000Z "),
        ];
        let restore = restore_from(&env(&pairs)).unwrap().unwrap();
        assert_eq!(
            restore.target,
            RestoreTarget::Time {
                asked: "2026-12-08T01:30:00.000Z".into(),
                stamp: "20261208T013000Z".into(),
            }
        );
        pairs.pop();
        pairs.push(("CLICKHOUSE_RECOVERY_TARGET_TIME", "yesterday"));
        assert!(restore_from(&env(&pairs)).is_err());
    }

    #[test]
    fn a_moment_is_utc_and_becomes_a_stamp() {
        for (raw, stamp) in [
            ("2026-12-08T01:30:00.000Z", "20261208T013000Z"),
            ("2026-12-08T01:30:00Z", "20261208T013000Z"),
            ("2026-12-08 01:30:00+00", "20261208T013000Z"),
            ("2026-12-08T23:59:59.123456+00:00", "20261208T235959Z"),
        ] {
            assert_eq!(target_stamp(raw).unwrap(), stamp, "{raw}");
        }
        for bad in [
            "",
            "2026-12-08",
            "2026-12-08T01:30:00",
            "2026-12-08T01:30:00-03:00",
            "2026-13-08T01:30:00Z",
            "2026-12-08T24:00:00Z",
            "2026-12-08T01:30:00.xZ",
            "20261208T013000Z",
            "2026-12-08T01:30:00Z'; DROP",
        ] {
            assert!(target_stamp(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn only_the_first_replica_backs_up_and_no_replica_restores() {
        let backup = backup_from(&env(BUCKET)).unwrap();
        let mut pairs = vec![("CLICKHOUSE_RESTORE_BACKUP", "c/full")];
        pairs.extend(BUCKET.iter().map(|(k, v)| match *k {
            "CLICKHOUSE_BACKUP_BUCKET" => ("CLICKHOUSE_RESTORE_FROM_BUCKET", *v),
            "CLICKHOUSE_BACKUP_KEY" => ("CLICKHOUSE_RESTORE_FROM_KEY", *v),
            "CLICKHOUSE_BACKUP_SECRET" => ("CLICKHOUSE_RESTORE_FROM_SECRET", *v),
            "CLICKHOUSE_BACKUP_ENDPOINT" => ("CLICKHOUSE_RESTORE_FROM_ENDPOINT", *v),
            _ => (*k, *v),
        }));
        let restore = restore_from(&env(&pairs)).unwrap();
        assert!(backup.is_some() && restore.is_some());
        let replica = |join_only| ReplicationConfig {
            keeper_hosts: vec![("k1".into(), 9181)],
            replica: "svc".into(),
            interserver_host: "ch".into(),
            interserver_password: "isp".into(),
            keeper_password: None,
            join_only,
            ca_host: None,
            database: None,
            max_delay_secs: 60,
            user: "default".into(),
            password: "pw".into(),
        };

        let (kept_backup, kept_restore, refused) =
            on_a_replica(None, backup.clone(), restore.clone());
        assert!(kept_backup.is_some() && kept_restore.is_some() && refused.is_empty());

        let (kept_backup, kept_restore, refused) =
            on_a_replica(Some(&replica(false)), backup.clone(), restore.clone());
        assert!(kept_backup.is_some() && kept_restore.is_none());
        assert_eq!(refused.len(), 1);

        let (kept_backup, kept_restore, refused) =
            on_a_replica(Some(&replica(true)), backup.clone(), None);
        assert!(kept_backup.is_none() && kept_restore.is_none());
        assert_eq!(refused.len(), 1);

        let (_, _, refused) = on_a_replica(Some(&replica(true)), None, None);
        assert!(refused.is_empty());
    }

    #[test]
    fn durations_take_a_unit() {
        assert_eq!(duration_secs("30").unwrap(), Some(30));
        assert_eq!(duration_secs("30s").unwrap(), Some(30));
        assert_eq!(duration_secs(" 15M ").unwrap(), Some(900));
        assert_eq!(duration_secs("6h").unwrap(), Some(21600));
        assert_eq!(duration_secs("7d").unwrap(), Some(604800));
        assert_eq!(duration_secs("0").unwrap(), None);
        assert_eq!(duration_secs("off").unwrap(), None);
        assert!(duration_secs("1w").is_err());
        assert!(duration_secs("h").is_err());
        assert!(duration_secs("-5m").is_err());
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
