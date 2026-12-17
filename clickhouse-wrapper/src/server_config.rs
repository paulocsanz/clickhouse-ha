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
//! - **SQL written for a cluster made by hand**, with replication on, as far
//!   as the release has a setting for it (see `render_replication_profile`
//!   and [`BetweenReplicas::cluster_macro`]): a Keeper path written in the
//!   statement is replaced by the server's own, `ON CLUSTER` on a table of a
//!   replicated database is dropped, the macro `cluster` exists, and a
//!   `Distributed` table over a database's cluster writes each row once
//!   (`render_clusters`).
//! - **A way to query every replica**, with replication on. Upstream gives
//!   the replicas of a replicated database no credential for each other
//!   (`default` with an empty password), and before 25.10 lists them by the
//!   container's hostname, which no other container resolves. The drop-in
//!   declares the secret they show each other and, up to 25.11, the cluster
//!   `all_replicas`: every replica that is up, by the name the others reach
//!   it at. From 25.12 the cluster named after the database is the one to
//!   query, and `all_replicas` is not declared (see `render_clusters`).
//!
//! - **Writes to Keeper through the server**, only for a start that has a
//!   database to register by hand (registration.rs, before 25.8).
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
use std::process::Command;
use tracing::warn;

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
/// The cluster of every replica that is up, for `clusterAllReplicas`. Each
/// replica registers itself under [`KEEPER_DISCOVERY`]; none needs the list.
const CLUSTER_NAME: &str = "all_replicas";
const KEEPER_DISCOVERY: &str = "/clickhouse/discovery";
/// The named collection every replicated database reads the credential of
/// its own cluster from (the cluster named after the database).
const CLUSTER_COLLECTION: &str = "railway_cluster";
/// The first release, as `(year, month)`, on which [`CLUSTER_NAME`] is
/// declared: the first whose discovery takes a secret. Before, a query sent
/// through it reaches the other replicas as a user with no password, which
/// they refuse.
const FIRST_RELEASE_WITH_DISCOVERY: (u32, u32) = (24, 1);
/// The last release on which it is declared: the last one that re-reads the
/// list of replicas on a timer.
const LAST_RELEASE_WITH_DISCOVERY: (u32, u32) = (25, 11);
/// The first release whose `database_replicated_allow_replicated_engine_arguments`
/// has the value 2, "take the arguments and use the default path instead".
/// Up to 24.8 the setting is a switch that is on: the path in the statement
/// is the table's path, and is stored with its macros unexpanded.
const FIRST_RELEASE_THAT_REPLACES_ENGINE_ARGUMENTS: (u32, u32) = (24, 9);
/// The first release with `ignore_on_cluster_for_replicated_database` (not on
/// 25.12, there on 26.1). A profile that names a setting the server does not
/// know stops the server.
const FIRST_RELEASE_THAT_IGNORES_ON_CLUSTER: (u32, u32) = (26, 1);
/// The first release whose replicated databases know the setting
/// `internal_replication` (not in 26.2.19, there in 26.3.1.896, the first
/// 26.3). An older server starts with the setting in its configuration, then
/// answers every `CREATE DATABASE ... ENGINE = Replicated` with `Unknown
/// setting 'internal_replication'` (code 115, on 26.1.12 and 26.2.19), and the
/// replica never becomes healthy.
const FIRST_RELEASE_WITH_INTERNAL_REPLICATION: (u32, u32) = (26, 3);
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
    replication: Option<(&ReplicationConfig, &BetweenReplicas)>,
    keeper_writes: bool,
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
    if let Some((replication, between)) = replication {
        xml.push_str(&render_replication(replication, between.cluster_macro(replication.database.as_deref())));
        xml.push_str(&render_clusters(&replication.interserver_host, between));
    }
    if keeper_writes {
        xml.push_str("    <allow_zookeeper_write>true</allow_zookeeper_write>\n");
    }
    xml.push_str("</clickhouse>\n");
    xml
}

fn render_replication(replication: &ReplicationConfig, cluster_macro: Option<&str>) -> String {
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
    let cluster_macro = cluster_macro
        .map(|cluster| format!("        <cluster>{}</cluster>\n", escape(cluster)))
        .unwrap_or_default();
    xml.push_str(&format!(
        "    <macros>\n\
         \x20       <shard>1</shard>\n\
         \x20       <replica>{}</replica>\n\
         {cluster_macro}\
         {databases}\
         \x20   </macros>\n\
         \x20   <interserver_http_host>{}</interserver_http_host>\n\
         \x20   <interserver_http_credentials>\n\
         \x20       <user>{CLUSTER_USER}</user>\n\
         \x20       <password>{}</password>\n\
         \x20   </interserver_http_credentials>\n",
        escape(&replication.replica),
        escape(&replication.interserver_host),
        escape(&replication.interserver_password),
        databases = render_replicated_databases(replication.database.as_deref()),
    ));
    xml.push_str(&crate::access::render_user_directories());
    xml
}

/// Two macros that Railway's build of the server reads (engine/make-patch.py):
/// with them, a plain `CREATE DATABASE` makes the database `Replicated` under
/// that path, on every replica of that cluster in the statement itself, and
/// `DROP DATABASE` of a replicated database runs on every replica too. The
/// official server does nothing with them. They are macros because the server
/// takes any macro and, from 25.x, does not start on a configuration element
/// it does not know.
///
/// The cluster is the one of the configured database (`CLICKHOUSE_DB`), on
/// every release: a statement run on a cluster only needs each replica to
/// find itself in the list, which holds from 23.3. A replica has that cluster
/// once it has the database, so nothing here acts while it is joining. Not
/// declared without a `CLICKHOUSE_DB`, or with one the reconciler leaves
/// alone.
fn render_replicated_databases(database: Option<&str>) -> String {
    match database {
        Some(database) if crate::replication::is_plain_name(database) => format!(
            "        <railway_databases_path>{KEEPER_DATABASES}</railway_databases_path>\n\
             \x20       <railway_databases_cluster>{database}</railway_databases_cluster>\n"
        ),
        _ => String::new(),
    }
}

/// What lets a query on one replica run on the others.
pub struct BetweenReplicas {
    /// What the replicas show each other instead of a user's password
    /// (tls.rs derives it from the secret they share): the query then runs
    /// on the other replica as the user who sent it, with that user's grants
    /// there, and no password is written here.
    pub secret: String,
    /// Whether the cluster `all_replicas` is declared.
    pub discovery: bool,
    /// Whether the macro `cluster` is declared (see [`Self::cluster_macro`]).
    pub names_a_cluster: bool,
    /// Whether the cluster of a replicated database is declared as one that
    /// replicates by itself (see `render_clusters`).
    pub internal_replication: bool,
}

impl BetweenReplicas {
    /// `release` is the server's, `None` when it could not be read: then
    /// `all_replicas` is left out, as on the newest release.
    pub fn new(secret: String, release: Option<(u32, u32)>) -> Self {
        Self {
            secret,
            discovery: release.is_some_and(|release| {
                (FIRST_RELEASE_WITH_DISCOVERY..=LAST_RELEASE_WITH_DISCOVERY).contains(&release)
            }),
            names_a_cluster: release.is_some_and(|release| release >= FIRST_RELEASE_THAT_REPLACES_ENGINE_ARGUMENTS),
            internal_replication: release.is_some_and(|release| release >= FIRST_RELEASE_WITH_INTERNAL_REPLICATION),
        }
    }

    /// What the macro `cluster` expands to: the cluster that reaches every
    /// replica on this release, `all_replicas` where it is declared and the
    /// one named after `database` (`CLICKHOUSE_DB`) after that. SQL written
    /// for a cluster made by hand uses the macro in Keeper paths
    /// (`/clickhouse/tables/{cluster}/{shard}/{table}`) and in `CREATE
    /// DATABASE ... ON CLUSTER '{cluster}'`; without it both fail with "No
    /// macro 'cluster' in config". It does not make `ON CLUSTER '{cluster}'`
    /// work on a table of a replicated database: before 26.1 the server
    /// compares the clause as written with the database's name, and from 26.1
    /// the profile drops the clause unread. Nor is it one spelling for
    /// `clusterAllReplicas`: 26.8 does not expand it there.
    ///
    /// The value changes at 25.12, so it must never reach a table's stored
    /// Keeper path: the table would look for its rows somewhere else after
    /// the upgrade. That is why the macro is declared only where the server
    /// replaces a path written in the statement with its own (from 24.9, see
    /// `render_replication_profile`); up to 24.8 the path is stored as
    /// written, `{cluster}` included. `None` as well when the release could
    /// not be read, and from 25.12 without a `CLICKHOUSE_DB`: no other
    /// cluster reaches every replica there (`default` is upstream's cluster
    /// of one local node).
    pub fn cluster_macro<'a>(&self, database: Option<&'a str>) -> Option<&'a str> {
        match (self.names_a_cluster, self.discovery) {
            (false, _) => None,
            (true, true) => Some(CLUSTER_NAME),
            (true, false) => database,
        }
    }
}

/// The server's release as `(year, month)`: `(25, 8)` for
/// `ClickHouse server version 25.8.33.6 (official build).`
fn parse_release(version_line: &str) -> Option<(u32, u32)> {
    let version = version_line
        .split_whitespace()
        .find(|word| word.starts_with(|c: char| c.is_ascii_digit()))?;
    let mut parts = version.split('.');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

/// Asks the server binary of this image which release it is.
pub fn server_release() -> Option<(u32, u32)> {
    let output = Command::new("clickhouse-server").arg("--version").output().ok()?;
    parse_release(&String::from_utf8_lossy(&output.stdout))
}

/// The two ways one query reaches every replica.
///
/// - Every replicated database reads the secret from the named collection,
///   for the cluster ClickHouse names after the database. From 25.10 that
///   cluster lists the replicas by `interserver_http_host`; before, by the
///   container's hostname, and no setting changes that.
///
///   From 26.3 that cluster is declared as replicating by itself
///   (`internal_replication`): an `INSERT` through a `Distributed` table over
///   it goes to one replica, and the replicated table carries the rows to the
///   others. Without it the insert goes to every replica and each copy is
///   replicated again: 50 rows written to the table and 10 through a
///   `Distributed` one counted 70 on each replica of a 26.11 without it, 60
///   with it.
/// - `all_replicas`, from 24.1 to 25.11: each replica registers `own_host` and its
///   native port in Keeper for as long as its session there lives, so the
///   cluster is the replicas that are up. The server reads `<discovery>`
///   only with the `allow_experimental_cluster_discovery` switch.
///
///   From 25.12 the server no longer re-reads the list on a timer: a replica
///   that lost its Keeper session while Keeper was out of reach is missing
///   from it until it restarts, and a query answers with fewer rows and no
///   error. So it is not declared there, where the database's own cluster
///   already answers.
///
/// `all_replicas` is not named `default`: a replicated database named
/// `default` already has a cluster of that name, and tables made on a
/// standalone server (`Distributed('default', ...)`) expect the stock one, a
/// single local node.
fn render_clusters(own_host: &str, between: &BetweenReplicas) -> String {
    let internal_replication = if between.internal_replication {
        "        <internal_replication>true</internal_replication>\n"
    } else {
        ""
    };
    let mut xml = format!(
        "    <database_replicated>\n\
         \x20       <collection_name>{CLUSTER_COLLECTION}</collection_name>\n\
         {internal_replication}\
         \x20   </database_replicated>\n\
         \x20   <named_collections>\n\
         \x20       <{CLUSTER_COLLECTION}>\n\
         \x20           <cluster_secret>{secret}</cluster_secret>\n\
         \x20       </{CLUSTER_COLLECTION}>\n\
         \x20   </named_collections>\n",
        secret = escape(&between.secret),
    );
    if between.discovery {
        xml.push_str(&format!(
            "    <allow_experimental_cluster_discovery>1</allow_experimental_cluster_discovery>\n\
             \x20   <remote_servers>\n\
             \x20       <{CLUSTER_NAME}>\n\
             \x20           <discovery>\n\
             \x20               <path>{KEEPER_DISCOVERY}/{CLUSTER_NAME}</path>\n\
             \x20               <my_hostname>{host}</my_hostname>\n\
             \x20               <secret>{secret}</secret>\n\
             \x20           </discovery>\n\
             \x20       </{CLUSTER_NAME}>\n\
             \x20   </remote_servers>\n",
            host = escape(own_host),
            secret = escape(&between.secret),
        ));
    }
    xml
}

/// The first release whose DDL can wait for the replicas that are up only
/// (`distributed_ddl_output_mode`, the `_only_active` values).
const FIRST_RELEASE_THAT_WAITS_FOR_THE_ACTIVE_ONLY: (u32, u32) = (24, 1);

/// The first release where a query sent `ON CLUSTER` waits for the hosts that
/// are up only, under the same mode. From 24.1 to 24.10 the mode covers a
/// replicated database's own queries and not `ON CLUSTER`.
const FIRST_RELEASE_WHOSE_ON_CLUSTER_WAITS_FOR_THE_ACTIVE_ONLY: (u32, u32) = (24, 11);

/// The releases after that one where `ON CLUSTER` waits for every host all the
/// same, on a replicated database's own cluster. 25.8 and 25.9 list the
/// replicas there by the container's hostname (host_name.rs), and the server
/// marks itself as up under the name the replicas reach each other at. The
/// query looks for the mark under the first name, finds it for no host, and
/// then waits for all of them.
const RELEASES_WHOSE_ON_CLUSTER_FINDS_NO_HOST_UP: std::ops::Range<(u32, u32)> = (25, 8)..(25, 10);

/// Whether a query sent `ON CLUSTER` stops waiting for a host that is down by
/// itself, under the `_only_active` mode.
fn on_cluster_waits_for_the_active_only(release: (u32, u32)) -> bool {
    release >= FIRST_RELEASE_WHOSE_ON_CLUSTER_WAITS_FOR_THE_ACTIVE_ONLY
        && !RELEASES_WHOSE_ON_CLUSTER_FINDS_NO_HOST_UP.contains(&release)
}

/// What a DDL query waits for, when it does not wait for the active replicas
/// only: this long, and then it answers without the replica that is missing.
const DDL_WAIT_SECONDS: u32 = 30;

/// How a DDL query waits for the other replicas, for every user: settings of
/// the `default` profile, which every other profile starts from.
///
/// A replicated database answers a DDL query once every replica has applied
/// it, the ones that are down or deleted included: three minutes, then
/// `TIMEOUT_EXCEEDED`, for a table that was created all the same. From 24.1
/// the query waits for the replicas that are up, and the answer lists the
/// other one as queued. Before, the server has no such mode: the query waits
/// [`DDL_WAIT_SECONDS`] and answers with an empty status for the replica that
/// did not report.
///
/// From 24.1 to 24.10, and on 25.8 and 25.9, a query sent `ON CLUSTER` still
/// waits for every host of the cluster, three minutes with one down: there the
/// wait is [`DDL_WAIT_SECONDS`] too, which a replicated database's own query
/// reaches only when a replica that is up has not applied it by then.
///
/// The mode is `null_status_on_timeout_only_active`, not `throw_only_active`:
/// 24.1 stops waiting with that one too, and then raises the timeout it did
/// not wait for.
///
/// Nothing is written for a release that cannot be read: a value the server
/// does not know stops it from starting.
fn render_ddl_settings(release: Option<(u32, u32)>) -> String {
    let Some(release) = release else {
        return String::new();
    };
    if on_cluster_waits_for_the_active_only(release) {
        "            <distributed_ddl_output_mode>null_status_on_timeout_only_active</distributed_ddl_output_mode>\n"
            .to_string()
    } else if release >= FIRST_RELEASE_THAT_WAITS_FOR_THE_ACTIVE_ONLY {
        format!(
            "            <distributed_ddl_output_mode>null_status_on_timeout_only_active</distributed_ddl_output_mode>\n\
             \x20           <distributed_ddl_task_timeout>{DDL_WAIT_SECONDS}</distributed_ddl_task_timeout>\n"
        )
    } else {
        format!(
            "            <distributed_ddl_output_mode>null_status_on_timeout</distributed_ddl_output_mode>\n\
             \x20           <distributed_ddl_task_timeout>{DDL_WAIT_SECONDS}</distributed_ddl_task_timeout>\n"
        )
    }
}

/// The profile the configured user gets with replication on. It is a profile
/// of its own, not a setting in `default`: the server recreates a replicated
/// database's tables on a new replica under the default profile, and with the
/// restriction there one existing `Log` table would stop that replica from
/// ever getting the others.
///
/// Next to the restriction, what lets SQL written for a cluster made by hand
/// run here. Each setting only where the release has it, since a profile
/// with a setting the server does not know stops the server; a release that
/// could not be read gets none of the gated ones.
///
/// - `database_replicated_allow_replicated_engine_arguments = 2`, from 24.9:
///   `ReplicatedMergeTree('/clickhouse/tables/{shard}/...', '{replica}')` is
///   taken, and the table gets the server's own path, not the one written.
///   From 24.9 the server's default refuses such a statement. Up to 24.8 the
///   setting is a switch that is already on (the path written is the path
///   used), so nothing is set there.
/// - `ignore_on_cluster_for_replicated_database`, from 26.1: `ON CLUSTER
///   <any name>` on a table of a replicated database is dropped, since the
///   database already runs the statement on every replica. Before 26.1 the
///   server takes only the database's own name there and refuses any other,
///   the macro `cluster` included, and has no setting for it.
///
/// Before 24.4 a `Replicated` database is created only with
/// `allow_experimental_database_replicated` on.
///
/// The `default` profile gets how DDL waits ([`render_ddl_settings`]).
pub fn render_replication_profile(user: &str, release: Option<(u32, u32)>) -> String {
    let from = |first: (u32, u32)| release.is_some_and(|release| release >= first);
    let mut settings = String::from(
        "            <database_replicated_allow_only_replicated_engine>1</database_replicated_allow_only_replicated_engine>\n",
    );
    if from(FIRST_RELEASE_THAT_REPLACES_ENGINE_ARGUMENTS) {
        settings.push_str(
            "            <database_replicated_allow_replicated_engine_arguments>2</database_replicated_allow_replicated_engine_arguments>\n",
        );
    }
    if from(FIRST_RELEASE_THAT_IGNORES_ON_CLUSTER) {
        settings.push_str(
            "            <ignore_on_cluster_for_replicated_database>1</ignore_on_cluster_for_replicated_database>\n",
        );
    }
    if release.is_some_and(|release| release < (24, 4)) {
        settings.push_str(
            "            <allow_experimental_database_replicated>1</allow_experimental_database_replicated>\n",
        );
    }
    let ddl = render_ddl_settings(release);
    let default_profile = if ddl.is_empty() {
        String::new()
    } else {
        format!("        <default>\n{ddl}        </default>\n")
    };
    format!(
        "<clickhouse>\n\
         \x20   <profiles>\n\
         {default_profile}\
         \x20       <{PROFILE}>\n\
         \x20           <profile>default</profile>\n\
         {settings}\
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

/// `release` is the server's ([`server_release`]). Called again before the
/// server is started a second time in the same container: what it reads from
/// the volume may have changed.
pub fn write(config: &Config, tls: Option<&TlsFiles>, release: Option<(u32, u32)>) -> Result<()> {
    let between = config
        .replication
        .as_ref()
        .map(|replication| -> Result<BetweenReplicas> {
            if release.is_none() {
                warn!("cannot read the server's release: the cluster all_replicas is not declared");
            }
            Ok(BetweenReplicas::new(crate::tls::query_secret(&replication.interserver_password)?, release))
        })
        .transpose()?;
    let xml = render(
        &config.log_level,
        tls,
        single_listen_host(),
        config.replication.as_ref().zip(between.as_ref()),
        config.replication.as_ref().is_some_and(|replication| !replication.join_only)
            && !crate::registration::by_the_server(release)
            && crate::registration::is_pending(&config.data_dir),
    );
    write_to(&config.config_d, &xml)?;
    if let Some(replication) = &config.replication {
        // The user name becomes an XML element: only a plain one is written.
        if crate::replication::is_plain_name(&replication.user) {
            write_to(Path::new(USERS_D), &render_replication_profile(&replication.user, release))?;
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

/// The first release whose server reads its certificate again when the files
/// change. An older one does only when it reads its configuration again,
/// which it does when a configuration file is newer than the last it read.
const FIRST_RELEASE_THAT_WATCHES_ITS_CERTIFICATE: (u32, u32) = (23, 8);

/// After the certificate was replaced under a running server: on a release
/// that does not watch the files, give the drop-in a new modification time,
/// so that the server reads its configuration, and with it the certificate,
/// again. The drop-in itself is unchanged.
pub fn reread_certificate(config_d: &Path, release: Option<(u32, u32)>) -> Result<()> {
    if release.is_none_or(|release| release >= FIRST_RELEASE_THAT_WATCHES_ITS_CERTIFICATE) {
        return Ok(());
    }
    let path = config_d.join(DROP_IN_NAME);
    std::fs::File::options()
        .append(true)
        .open(&path)
        .and_then(|file| file.set_modified(std::time::SystemTime::now()))
        .with_context(|| format!("failed to touch {}", path.display()))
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
        let xml = render("information", None, None, None, false);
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
        let xml = render("information", None, Some("::"), None, false);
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
        let xml = render("debug", Some(&files), None, None, false);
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
        let between = BetweenReplicas::new("derived".into(), Some((25, 8)));
        let xml = render("information", None, None, Some((&replication, &between)), false);
        assert!(xml.contains("<node><host>k1.internal</host><port>9181</port></node>"));
        assert!(xml.contains("<node><host>k2.internal</host><port>9181</port></node>"));
        assert!(xml.contains("<replica>svc-1</replica>"));
        assert!(xml.contains("<interserver_http_host>ch-1.internal</interserver_http_host>"));
        assert!(xml.contains("<password>a&amp;b</password>"));
        assert!(xml.contains("<identity>clickhouse:k-secret</identity>"));
        // What the replicas show each other is the derived secret, never the
        // one they share.
        assert!(xml.contains("<cluster_secret>derived</cluster_secret>"));
        assert!(xml.contains("<secret>derived</secret>"));
        assert_eq!(xml.matches("a&amp;b").count(), 1);
        let open = ReplicationConfig { keeper_password: None, ..replication.clone() };
        assert!(!render("information", None, None, Some((&open, &between)), false).contains("<identity>"));
        // Only a start with a database to register by hand writes to Keeper.
        assert!(!xml.contains("allow_zookeeper_write"));
        assert!(render("information", None, None, Some((&replication, &between)), true)
            .contains("<allow_zookeeper_write>true</allow_zookeeper_write>"));
        // The server's own password never lands in this file.
        assert!(!xml.contains(">pw<"));
    }

    #[test]
    fn replication_declares_the_secret_between_replicas_and_the_cluster_of_all_of_them() {
        let xml = render_clusters("ch-1.internal", &BetweenReplicas::new("derived".into(), Some((25, 8))));
        // Every replicated database reads the secret of its own cluster.
        assert!(xml.contains("<database_replicated>\n        <collection_name>railway_cluster</collection_name>"));
        assert!(xml.contains("<railway_cluster>\n            <cluster_secret>derived</cluster_secret>"));
        // The cluster of every replica: this one registers the name the
        // others reach it at, not the container's hostname.
        assert!(xml.contains("<allow_experimental_cluster_discovery>1</allow_experimental_cluster_discovery>"));
        assert!(xml.contains("<all_replicas>\n            <discovery>"));
        assert!(xml.contains("<path>/clickhouse/discovery/all_replicas</path>"));
        assert!(xml.contains("<my_hostname>ch-1.internal</my_hostname>"));
        assert!(xml.contains("<secret>derived</secret>"));
        // No user and no password: the query runs as the user who sent it.
        assert!(!xml.contains("<user>") && !xml.contains("password"));
        // Without replication there is no other replica to query.
        assert!(!render("information", None, None, None, false).contains("remote_servers"));
    }

    #[test]
    fn all_replicas_is_declared_only_where_it_takes_a_secret_and_re_reads_the_list() {
        let declares = |release| {
            let xml = render_clusters("ch-1.internal", &BetweenReplicas::new("derived".into(), release));
            // The secret of a database's own cluster is there on every release.
            assert!(xml.contains("<cluster_secret>derived</cluster_secret>"));
            assert_eq!(xml.contains("<discovery>"), xml.contains("allow_experimental_cluster_discovery"));
            xml.contains("<all_replicas>")
        };
        // Before 24.1 its discovery takes no secret.
        assert!(!declares(Some((23, 3))));
        assert!(!declares(Some((23, 12))));
        assert!(declares(Some((24, 1))));
        assert!(declares(Some((25, 8))));
        assert!(declares(Some((25, 11))));
        assert!(!declares(Some((25, 12))));
        assert!(!declares(Some((26, 1))));
        assert!(!declares(Some((26, 11))));
        // A release that cannot be read is taken for a new one.
        assert!(!declares(None));
    }

    #[test]
    fn the_cluster_of_a_replicated_database_replicates_by_itself_from_26_3() {
        let block = |release| {
            let xml = render_clusters("ch-1.internal", &BetweenReplicas::new("derived".into(), release));
            let (start, end) = (xml.find("<database_replicated>").unwrap(), xml.find("</database_replicated>").unwrap());
            xml[start..end].split_whitespace().collect::<Vec<_>>().join("")
        };
        const WITHOUT: &str = "<database_replicated><collection_name>railway_cluster</collection_name>";
        const WITH: &str = "<database_replicated><collection_name>railway_cluster</collection_name>\
                            <internal_replication>true</internal_replication>";
        // A server that does not know the setting must not be handed it.
        for release in [Some((23, 3)), Some((25, 8)), Some((26, 1)), Some((26, 2)), None] {
            assert_eq!(block(release), WITHOUT);
        }
        for release in [Some((26, 3)), Some((26, 8)), Some((26, 11))] {
            assert_eq!(block(release), WITH);
        }
    }

    #[test]
    fn a_server_before_23_8_is_made_to_read_its_certificate_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DROP_IN_NAME);
        std::fs::write(&path, "<clickhouse/>").unwrap();
        let long_ago = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        std::fs::File::options().append(true).open(&path).unwrap().set_modified(long_ago).unwrap();
        let modified = || std::fs::metadata(&path).unwrap().modified().unwrap();

        // A server that watches the files, and one whose release is unknown, are left alone.
        reread_certificate(dir.path(), Some((23, 8))).unwrap();
        reread_certificate(dir.path(), None).unwrap();
        assert_eq!(modified(), long_ago);

        reread_certificate(dir.path(), Some((23, 3))).unwrap();
        assert!(modified() > long_ago);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "<clickhouse/>");
    }

    #[test]
    fn the_release_is_read_from_the_version_line() {
        assert_eq!(parse_release("ClickHouse server version 25.8.33.6 (official build).\n"), Some((25, 8)));
        assert_eq!(parse_release("ClickHouse server version 26.11.1.2-testing (official build)."), Some((26, 11)));
        assert_eq!(parse_release(""), None);
        assert_eq!(parse_release("ClickHouse server version unknown"), None);
    }

    #[test]
    fn the_configured_user_gets_the_restricting_profile() {
        let xml = render_replication_profile("default", Some((24, 8)));
        assert!(xml.contains("<railway_replicated>\n            <profile>default</profile>"));
        assert!(xml.contains("<default>\n            <profile>railway_replicated</profile>"));
        assert!(xml.contains(
            "<database_replicated_allow_only_replicated_engine>1</database_replicated_allow_only_replicated_engine>"
        ));
        assert!(!xml.contains("experimental"));
        // Before 24.4 the database engine itself is behind a setting.
        let old = render_replication_profile("default", Some((24, 3)));
        assert!(old.contains(
            "<allow_experimental_database_replicated>1</allow_experimental_database_replicated>\n        </railway_replicated>"
        ));
        assert!(!render_replication_profile("default", Some((24, 4))).contains("experimental"));
        assert!(!render_replication_profile("default", None).contains("experimental"));
    }

    #[test]
    fn the_profile_takes_sql_written_for_a_cluster_made_by_hand_where_the_release_can() {
        const ARGUMENTS: &str =
            "<database_replicated_allow_replicated_engine_arguments>2</database_replicated_allow_replicated_engine_arguments>";
        const ON_CLUSTER: &str = "<ignore_on_cluster_for_replicated_database>1</ignore_on_cluster_for_replicated_database>";
        let has = |release, setting: &str| render_replication_profile("railway", release).contains(setting);
        // The default engine is the server's own: with a replicated one, a
        // table with no ENGINE in a database that is not replicated fails.
        for release in [Some((23, 3)), Some((24, 8)), Some((25, 8)), Some((26, 11)), None] {
            assert!(!has(release, "default_table_engine"));
        }
        // Up to 24.8 the arguments setting is a switch that is on, and has no value 2.
        assert!(!has(Some((23, 3)), ARGUMENTS));
        assert!(!has(Some((24, 8)), ARGUMENTS));
        assert!(has(Some((24, 9)), ARGUMENTS));
        assert!(has(Some((25, 8)), ARGUMENTS));
        assert!(has(Some((26, 11)), ARGUMENTS));
        // 25.12 does not know the ON CLUSTER setting and would not start with it.
        assert!(!has(Some((24, 9)), ON_CLUSTER));
        assert!(!has(Some((25, 8)), ON_CLUSTER));
        assert!(!has(Some((25, 12)), ON_CLUSTER));
        assert!(has(Some((26, 1)), ON_CLUSTER));
        assert!(has(Some((26, 8)), ON_CLUSTER));
        // A release that cannot be read gets no setting an older server would not know.
        assert!(!has(None, ARGUMENTS));
        assert!(!has(None, ON_CLUSTER));
        // No setting of the profile lands in the default one, which holds
        // only how DDL waits: replica recovery runs under it.
        let xml = render_replication_profile("railway", Some((26, 8)));
        let (start, end) = (xml.find("<default>").unwrap(), xml.find("</default>").unwrap());
        let default_profile = &xml[start..end];
        assert!(default_profile.contains("distributed_ddl_output_mode"));
        assert!(!default_profile.contains("database_replicated_allow"));
        assert!(!default_profile.contains("ignore_on_cluster"));
        assert_eq!(xml.matches(ARGUMENTS).count(), 1);
        assert_eq!(xml.matches(ON_CLUSTER).count(), 1);
    }

    #[test]
    fn the_macro_cluster_names_the_cluster_that_reaches_every_replica() {
        let named = |release, database| {
            BetweenReplicas::new("derived".into(), release).cluster_macro(database).map(str::to_owned)
        };
        // Up to 24.8 a path written in a statement is stored as written: no
        // macro whose value changes later may be in it.
        assert_eq!(named(Some((23, 3)), Some("railway")), None);
        assert_eq!(named(Some((24, 1)), Some("railway")), None);
        assert_eq!(named(Some((24, 8)), Some("railway")), None);
        // Where all_replicas is declared, it is the one.
        assert_eq!(named(Some((24, 9)), Some("railway")).as_deref(), Some("all_replicas"));
        assert_eq!(named(Some((25, 11)), Some("railway")).as_deref(), Some("all_replicas"));
        assert_eq!(named(Some((25, 11)), None).as_deref(), Some("all_replicas"));
        // From 25.12, the cluster of the configured database.
        assert_eq!(named(Some((25, 12)), Some("railway")).as_deref(), Some("railway"));
        assert_eq!(named(Some((26, 11)), Some("railway")).as_deref(), Some("railway"));
        assert_eq!(named(Some((26, 11)), None), None);
        assert_eq!(named(None, Some("railway")), None);
    }

    #[test]
    fn the_server_is_told_where_a_database_made_later_goes() {
        assert_eq!(
            render_replicated_databases(Some("railway")),
            "        <railway_databases_path>/clickhouse/databases</railway_databases_path>\n        \
             <railway_databases_cluster>railway</railway_databases_cluster>\n"
        );
        assert_eq!(render_replicated_databases(None), "");
        assert_eq!(render_replicated_databases(Some("my-db")), "");
    }

    #[test]
    fn the_macro_cluster_is_written_next_to_shard_and_replica() {
        let replication = ReplicationConfig {
            keeper_hosts: vec![("k1.internal".into(), 9181)],
            replica: "svc-1".into(),
            interserver_host: "ch-1.internal".into(),
            interserver_password: "secret".into(),
            keeper_password: None,
            join_only: false,
            ca_host: None,
            database: Some("a<b".into()),
            max_delay_secs: 60,
            user: "railway".into(),
            password: "pw".into(),
        };
        let macros = |release| {
            let between = BetweenReplicas::new("derived".into(), release);
            let xml = render("information", None, None, Some((&replication, &between)), false);
            let (start, end) = (xml.find("<macros>").unwrap(), xml.find("</macros>").unwrap());
            xml[start..end].split_whitespace().collect::<Vec<_>>().join("")
        };
        assert_eq!(macros(Some((24, 8))), "<macros><shard>1</shard><replica>svc-1</replica>");
        assert_eq!(
            macros(Some((25, 8))),
            "<macros><shard>1</shard><replica>svc-1</replica><cluster>all_replicas</cluster>"
        );
        assert_eq!(macros(Some((26, 8))), "<macros><shard>1</shard><replica>svc-1</replica><cluster>a&lt;b</cluster>");
        let unnamed = ReplicationConfig { database: None, ..replication.clone() };
        let between = BetweenReplicas::new("derived".into(), Some((26, 8)));
        assert!(!render("information", None, None, Some((&unnamed, &between)), false).contains("<cluster>"));
    }

    #[test]
    fn ddl_does_not_wait_for_a_replica_that_is_down() {
        let active_only = "<profiles>\n        <default>\n            \
             <distributed_ddl_output_mode>null_status_on_timeout_only_active</distributed_ddl_output_mode>\n";
        for release in [(24, 11), (24, 12), (25, 7), (25, 10), (25, 12), (26, 8)] {
            let xml = render_replication_profile("railway", Some(release));
            assert!(xml.contains(&format!(
                "{active_only}        </default>\n        <railway_replicated>"
            )));
            assert!(!xml.contains("distributed_ddl_task_timeout"));
        }
        // From 24.1 to 24.10 the mode leaves `ON CLUSTER` out, and on 25.8 and
        // 25.9 `ON CLUSTER` finds no host up: a bounded wait too.
        for release in [(24, 1), (24, 8), (24, 10), (25, 8), (25, 9)] {
            let xml = render_replication_profile("railway", Some(release));
            assert!(xml.contains(&format!(
                "{active_only}            <distributed_ddl_task_timeout>30</distributed_ddl_task_timeout>\n        \
                 </default>\n        <railway_replicated>"
            )));
        }
        // Before 24.1 the server has no such mode: a bounded wait instead.
        let old = render_replication_profile("railway", Some((23, 12)));
        assert!(old.contains(
            "<distributed_ddl_output_mode>null_status_on_timeout</distributed_ddl_output_mode>\n            \
             <distributed_ddl_task_timeout>30</distributed_ddl_task_timeout>\n        </default>"
        ));
        assert!(!old.contains("only_active"));
    }

    #[test]
    fn a_release_that_cannot_be_read_gets_no_ddl_setting() {
        let xml = render_replication_profile("railway", None);
        assert!(!xml.contains("distributed_ddl"));
        assert!(xml.contains("<profiles>\n        <railway_replicated>"));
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
