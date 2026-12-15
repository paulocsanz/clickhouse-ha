//! The server configuration drop-in the wrapper owns.
//!
//! Written to `config.d/railway.xml` before the server starts; ClickHouse
//! merges it over the image's `config.xml`. It carries only what differs from
//! upstream:
//!
//! - **Logs go to the console, as JSON.** Upstream writes log files inside
//!   the container and prints nothing unless it has a terminal, so a platform
//!   that reads stdout/stderr shows an empty log. The files are removed (they
//!   would grow in the container filesystem) and the level drops from `trace`
//!   to `information`.
//! - **TLS listeners** on 8443 (HTTP) and 9440 (native), next to the plain
//!   ones, with the certificate tls.rs keeps on the volume.
//! - **One listen address when one is enough.** Upstream listens on `::` and
//!   on `0.0.0.0`. Where `::` already takes IPv4 the second bind fails, and the
//!   server logs a warning per port on every start. Where no interface but
//!   loopback has an IPv6 address, only `0.0.0.0` is used: releases before 26
//!   refuse to start on a `::` they cannot resolve.
//!
//! - **The operator's own XML**, from `CLICKHOUSE_EXTRA_CONFIG_XML` and
//!   `CLICKHOUSE_EXTRA_USERS_XML`: the variables the community ClickHouse
//!   template applies with a start command, which this image replaces. Each is
//!   written as `extra.xml`, a name that merges before the wrapper's own
//!   drop-in, so what the wrapper sets (listeners, TLS, replication) wins.
//!
//! - **A retention for the `system.*_log` tables**, in a drop-in of its own
//!   that merges before the operator's (log_retention.rs).
//!
//! - **Replication**, when it is on: the Keeper nodes, this replica's macros,
//!   the host the other replicas fetch from, and the shared interserver
//!   credential. A drop-in in `users.d` makes a replicated database refuse a
//!   table that would not replicate (`ENGINE = MergeTree`): the table would
//!   exist on every replica with different rows on each.
//!
//! A second drop-in goes to the client's `config.d`: `clickhouse-client` picks
//! the host from `CLICKHOUSE_HOST` and tries TLS first for a host that is not
//! local. Without the CA it rejects the certificate, falls back to the plain
//! port, and the server logs two errors per client call.

use crate::config::{Config, ReplicationConfig};
use crate::tls::TlsFiles;
use anyhow::{Context, Result};
use std::io::ErrorKind;
use std::net::{Ipv4Addr, Ipv6Addr, TcpListener};
use std::path::Path;

pub const DROP_IN_NAME: &str = "railway.xml";
/// The operator's XML. ClickHouse merges drop-ins in name order, last wins:
/// this one sorts before `railway.xml`.
pub const EXTRA_DROP_IN_NAME: &str = "extra.xml";
pub const CLIENT_CONFIG_D: &str = "/etc/clickhouse-client/config.d";
pub const USERS_D: &str = "/etc/clickhouse-server/users.d";
/// Every replicated database lives under this path in Keeper.
pub const KEEPER_DATABASES: &str = "/clickhouse/databases";
/// The name the replicas authenticate to Keeper under.
pub const KEEPER_USER: &str = "clickhouse";
/// The user the replicas of one cluster authenticate to each other as.
const CLUSTER_USER: &str = "clickhouse";
const PROFILE: &str = "railway_replicated";
pub const HTTPS_PORT: u16 = 8443;
pub const NATIVE_TLS_PORT: u16 = 9440;

/// Whether an interface other than loopback has an IPv6 address, from
/// `/proc/net/if_inet6` (one address per line, the interface name last).
fn has_ipv6_beyond_loopback(if_inet6: &str) -> bool {
    if_inet6
        .lines()
        .filter_map(|line| line.split_whitespace().last())
        .any(|interface| interface != "lo")
}

/// The single address that covers every interface, or `None` when both of
/// upstream's are needed (IPv6 sockets that do not take IPv4).
pub fn single_listen_host() -> Option<&'static str> {
    // A `::` socket binds on such a host, but ClickHouse before 26 resolves
    // the address first and fails ("Address family for hostname not
    // supported"), which stops Keeper and the server at boot.
    let if_inet6 = std::fs::read_to_string("/proc/net/if_inet6").unwrap_or_default();
    if !has_ipv6_beyond_loopback(&if_inet6) {
        return Some("0.0.0.0");
    }
    let Ok(v6) = TcpListener::bind((Ipv6Addr::UNSPECIFIED, 0)) else {
        return Some("0.0.0.0");
    };
    let port = v6.local_addr().ok()?.port();
    match TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)) {
        Err(e) if e.kind() == ErrorKind::AddrInUse => Some("::"),
        _ => None,
    }
}

pub fn render(
    log_level: &str,
    tls: Option<&TlsFiles>,
    listen_host: Option<&str>,
    replication: Option<&ReplicationConfig>,
) -> String {
    let mut xml = String::from("<clickhouse>\n");
    if let Some(host) = listen_host {
        xml.push_str(&format!(
            "    <listen_host remove=\"remove\"/>\n\
             \x20   <listen_host>{}</listen_host>\n",
            escape(host)
        ));
    }
    xml.push_str(&format!(
        "    <logger>\n\
         \x20       <level>{level}</level>\n\
         \x20       <console>1</console>\n\
         \x20       <log remove=\"remove\"/>\n\
         \x20       <errorlog remove=\"remove\"/>\n\
         \x20       <formatting>\n\
         \x20           <type>json</type>\n\
         \x20       </formatting>\n\
         \x20   </logger>\n",
        level = escape(log_level)
    ));
    if let Some(tls) = tls {
        xml.push_str(&format!(
            "    <https_port>{HTTPS_PORT}</https_port>\n\
             \x20   <tcp_port_secure>{NATIVE_TLS_PORT}</tcp_port_secure>\n\
             \x20   <openSSL>\n\
             \x20       <server>\n\
             \x20           <certificateFile>{cert}</certificateFile>\n\
             \x20           <privateKeyFile>{key}</privateKeyFile>\n\
             \x20           <verificationMode>none</verificationMode>\n\
             \x20           <disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols>\n\
             \x20           <preferServerCiphers>true</preferServerCiphers>\n\
             \x20       </server>\n\
             \x20   </openSSL>\n",
            cert = escape(&tls.cert.to_string_lossy()),
            key = escape(&tls.key.to_string_lossy()),
        ));
    }
    if let Some(replication) = replication {
        xml.push_str(&render_replication(replication));
    }
    xml.push_str("</clickhouse>\n");
    xml
}

fn render_replication(replication: &ReplicationConfig) -> String {
    let mut xml = String::from("    <zookeeper>\n");
    for (host, port) in &replication.keeper_hosts {
        xml.push_str(&format!(
            "        <node><host>{}</host><port>{port}</port></node>\n",
            escape(host)
        ));
    }
    // With an identity the server creates its nodes for that identity only:
    // a session without it can neither read nor change them.
    if let Some(password) = &replication.keeper_password {
        xml.push_str(&format!(
            "        <identity>{KEEPER_USER}:{}</identity>\n",
            escape(password)
        ));
    }
    xml.push_str("    </zookeeper>\n");
    xml.push_str(&format!(
        "    <macros>\n\
         \x20       <shard>1</shard>\n\
         \x20       <replica>{}</replica>\n\
         \x20   </macros>\n\
         \x20   <interserver_http_host>{}</interserver_http_host>\n\
         \x20   <interserver_http_credentials>\n\
         \x20       <user>{CLUSTER_USER}</user>\n\
         \x20       <password>{}</password>\n\
         \x20   </interserver_http_credentials>\n",
        escape(&replication.replica),
        escape(&replication.interserver_host),
        escape(&replication.interserver_password)
    ));
    xml
}

/// The profile the configured user gets with replication on. It is a profile
/// of its own, not a setting in `default`: the server recreates a replicated
/// database's tables on a new replica under the default profile, and with the
/// restriction there one existing `Log` table would stop that replica from
/// ever getting the others.
pub fn render_replication_profile(user: &str) -> String {
    format!(
        "<clickhouse>\n\
         \x20   <profiles>\n\
         \x20       <{PROFILE}>\n\
         \x20           <profile>default</profile>\n\
         \x20           <database_replicated_allow_only_replicated_engine>1</database_replicated_allow_only_replicated_engine>\n\
         \x20       </{PROFILE}>\n\
         \x20   </profiles>\n\
         \x20   <users>\n\
         \x20       <{user}>\n\
         \x20           <profile>{PROFILE}</profile>\n\
         \x20       </{user}>\n\
         \x20   </users>\n\
         </clickhouse>\n"
    )
}

pub fn render_client(tls: &TlsFiles) -> String {
    format!(
        "<config>\n\
         \x20   <openSSL>\n\
         \x20       <client>\n\
         \x20           <caConfig>{}</caConfig>\n\
         \x20       </client>\n\
         \x20   </openSSL>\n\
         </config>\n",
        escape(&tls.ca.to_string_lossy())
    )
}

pub fn write(config: &Config, tls: Option<&TlsFiles>) -> Result<()> {
    let xml = render(
        &config.log_level,
        tls,
        single_listen_host(),
        config.replication.as_ref(),
    );
    write_to(&config.config_d, &xml)?;
    if let Some(replication) = &config.replication {
        // The user name becomes an XML element: only a plain one is written.
        if crate::replication::is_plain_name(&replication.user) {
            write_to(Path::new(USERS_D), &render_replication_profile(&replication.user))?;
        }
    }
    if let Some(tls) = tls {
        write_client(tls)?;
    }
    let extra_config = std::env::var("CLICKHOUSE_EXTRA_CONFIG_XML").ok();
    crate::log_retention::write(
        &config.config_d,
        config.log_retention_days,
        Path::new(crate::log_retention::UPSTREAM_CONFIG),
        extra_config.as_deref(),
    )?;
    write_extra(&config.config_d, extra_config.as_deref())?;
    write_extra(Path::new(USERS_D), std::env::var("CLICKHOUSE_EXTRA_USERS_XML").ok().as_deref())?;
    Ok(())
}

/// Write the operator's XML as a drop-in of its own, or remove the one a
/// previous start wrote when the variable is gone (the container's filesystem
/// outlives a restart of the process).
pub fn write_extra(config_d: &Path, xml: Option<&str>) -> Result<()> {
    match xml.filter(|xml| !xml.trim().is_empty()) {
        Some(xml) => write_drop_in(config_d, EXTRA_DROP_IN_NAME, &format!("{}\n", xml.trim_end())),
        None => match std::fs::remove_file(config_d.join(EXTRA_DROP_IN_NAME)) {
            Err(e) if e.kind() != ErrorKind::NotFound => {
                Err(e).with_context(|| format!("failed to remove {}", config_d.join(EXTRA_DROP_IN_NAME).display()))
            }
            _ => Ok(()),
        },
    }
}

/// Point `clickhouse-client` in this container at the CA that signed the
/// server's certificate.
pub fn write_client(tls: &TlsFiles) -> Result<()> {
    write_to(Path::new(CLIENT_CONFIG_D), &render_client(tls))
}

fn write_to(config_d: &Path, xml: &str) -> Result<()> {
    write_drop_in(config_d, DROP_IN_NAME, xml)
}

/// A drop-in only the server user reads.
pub fn write_drop_in(config_d: &Path, name: &str, xml: &str) -> Result<()> {
    std::fs::create_dir_all(config_d)
        .with_context(|| format!("failed to create {}", config_d.display()))?;
    let path = config_d.join(name);
    std::fs::write(&path, xml).with_context(|| format!("failed to write {}", path.display()))?;
    // The drop-in can carry the cluster's or a bucket's credentials: the
    // server user reads it, nobody else does.
    crate::tls::hand_to_server_user(config_d, &[&path])?;
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o640))
        .with_context(|| format!("failed to restrict {}", path.display()))
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn without_tls_only_the_logger_is_configured() {
        let xml = render("information", None, None, None);
        assert!(xml.contains("<level>information</level>"));
        assert!(xml.contains("<console>1</console>"));
        assert!(xml.contains("<log remove=\"remove\"/>"));
        assert!(xml.contains("<type>json</type>"));
        assert!(!xml.contains("https_port"));
        assert!(!xml.contains("openSSL"));
        assert!(!xml.contains("listen_host"));
    }

    #[test]
    fn a_single_listen_host_replaces_both_of_upstream() {
        let xml = render("information", None, Some("::"), None);
        assert!(xml.contains("<listen_host remove=\"remove\"/>\n    <listen_host>::</listen_host>"));
    }

    #[test]
    fn the_client_trusts_the_ca_on_the_volume() {
        let files = TlsFiles {
            ca: PathBuf::from("/data/railway-tls/ca.crt"),
            cert: PathBuf::from("/data/railway-tls/server.crt"),
            key: PathBuf::from("/data/railway-tls/server.key"),
        };
        assert!(render_client(&files).contains("<caConfig>/data/railway-tls/ca.crt</caConfig>"));
    }

    #[test]
    fn with_tls_both_secure_listeners_point_at_the_certificate() {
        let files = TlsFiles {
            ca: PathBuf::from("/data/railway-tls/ca.crt"),
            cert: PathBuf::from("/data/railway-tls/server.crt"),
            key: PathBuf::from("/data/railway-tls/server.key"),
        };
        let xml = render("debug", Some(&files), None, None);
        assert!(xml.contains("<https_port>8443</https_port>"));
        assert!(xml.contains("<tcp_port_secure>9440</tcp_port_secure>"));
        assert!(xml.contains("<certificateFile>/data/railway-tls/server.crt</certificateFile>"));
        assert!(xml.contains("<privateKeyFile>/data/railway-tls/server.key</privateKeyFile>"));
    }

    #[test]
    fn replication_declares_keeper_the_replica_and_the_credentials() {
        let replication = ReplicationConfig {
            keeper_hosts: vec![("k1.internal".into(), 9181), ("k2.internal".into(), 9181)],
            replica: "svc-1".into(),
            interserver_host: "ch-1.internal".into(),
            interserver_password: "a&b".into(),
            keeper_password: Some("k-secret".into()),
            join_only: false,
            ca_host: None,
            database: Some("railway".into()),
            max_delay_secs: 60,
            user: "default".into(),
            password: "pw".into(),
        };
        let xml = render("information", None, None, Some(&replication));
        assert!(xml.contains("<node><host>k1.internal</host><port>9181</port></node>"));
        assert!(xml.contains("<node><host>k2.internal</host><port>9181</port></node>"));
        assert!(xml.contains("<replica>svc-1</replica>"));
        assert!(xml.contains("<interserver_http_host>ch-1.internal</interserver_http_host>"));
        assert!(xml.contains("<password>a&amp;b</password>"));
        assert!(xml.contains("<identity>clickhouse:k-secret</identity>"));
        let open = ReplicationConfig { keeper_password: None, ..replication.clone() };
        assert!(!render("information", None, None, Some(&open)).contains("<identity>"));
        // The server's own password never lands in this file.
        assert!(!xml.contains(">pw<"));
    }

    #[test]
    fn the_configured_user_gets_the_restricting_profile() {
        let xml = render_replication_profile("default");
        assert!(xml.contains("<railway_replicated>\n            <profile>default</profile>"));
        assert!(xml.contains("<default>\n            <profile>railway_replicated</profile>"));
    }

    #[test]
    fn only_an_interface_other_than_loopback_counts_as_ipv6() {
        let loopback = "00000000000000000000000000000001 01 80 10 80       lo\n";
        let eth = "fd12345678900000000000000000000a 02 40 00 80     eth0\n";
        assert!(!has_ipv6_beyond_loopback(""));
        assert!(!has_ipv6_beyond_loopback(loopback));
        assert!(has_ipv6_beyond_loopback(&format!("{loopback}{eth}")));
    }

    #[test]
    fn the_operators_xml_is_written_before_the_wrappers_and_removed_with_its_variable() {
        let dir = tempfile::tempdir().unwrap();
        let config_d = dir.path().join("config.d");
        let extra = config_d.join(EXTRA_DROP_IN_NAME);
        assert!(EXTRA_DROP_IN_NAME < DROP_IN_NAME);

        write_extra(&config_d, None).unwrap();
        assert!(!extra.exists());

        write_extra(&config_d, Some("<clickhouse><trace_log remove=\"remove\"/></clickhouse>")).unwrap();
        assert_eq!(
            std::fs::read_to_string(&extra).unwrap(),
            "<clickhouse><trace_log remove=\"remove\"/></clickhouse>\n"
        );

        write_extra(&config_d, Some("  \n")).unwrap();
        assert!(!extra.exists());
    }

    #[test]
    fn the_drop_in_is_written_under_config_d() {
        let dir = tempfile::tempdir().unwrap();
        let config_d = dir.path().join("config.d");
        write_to(&config_d, "<clickhouse/>\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(config_d.join(DROP_IN_NAME)).unwrap(),
            "<clickhouse/>\n"
        );
    }
}
