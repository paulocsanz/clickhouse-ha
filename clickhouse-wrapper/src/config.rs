//! Wrapper configuration, read once from the environment at boot.
//!
//! The wrapper never needs the ClickHouse password itself: the upstream
//! entrypoint writes it into `users.d` from `CLICKHOUSE_PASSWORD`, and the
//! health probe uses `/ping`, which takes no credential. The wrapper only
//! refuses to boot when no password would be set at all.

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
            hostnames: certificate_hostnames(&[
                std::env::var("RAILWAY_TCP_PROXY_DOMAIN").ok(),
                std::env::var("RAILWAY_PUBLIC_DOMAIN").ok(),
                std::env::var("RAILWAY_PRIVATE_DOMAIN").ok(),
            ]),
        });

        Ok(Self {
            data_dir: PathBuf::from(String::env_or(
                "CLICKHOUSE_DATA_DIR",
                "/var/lib/clickhouse",
            )),
            config_d: PathBuf::from("/etc/clickhouse-server/config.d"),
            http_port: u16::env_parse("CLICKHOUSE_HTTP_PORT", 8123),
            health_port: u16::env_parse("HEALTH_PORT", 8080),
            log_level: log_level(std::env::var("CLICKHOUSE_LOG_LEVEL").ok().as_deref()),
            tls,
            shutdown_timeout_secs: u64::env_parse("CLICKHOUSE_SHUTDOWN_TIMEOUT", 60),
        })
    }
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

fn is_hostname(value: &str) -> bool {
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
}
