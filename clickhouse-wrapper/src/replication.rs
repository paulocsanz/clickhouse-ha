//! What the wrapper does for a server with replication on.
//!
//! ClickHouse replicates a table only when its engine is a `Replicated*` one,
//! and replicates the list of tables only inside a database whose engine is
//! `Replicated`. A service that was standalone has neither. Two steps close
//! the gap, so that turning replication on needs no query from the user:
//!
//! **Before the server starts** (`convert_offline`), on the data directory:
//! every user database that is still `Atomic` is declared `Replicated`, and
//! every `MergeTree`-family table in it gets the `convert_to_replicated` flag
//! the server acts on while loading. Both are edits ClickHouse documents or
//! reads back as its own; nothing is copied or rewritten.
//!
//! **Once the server answers** (`Reconciler`), through queries:
//!
//! - A local replicated database that Keeper does not know is registered
//!   there (`SYSTEM RESTORE DATABASE REPLICA`). Only the node without
//!   `CLICKHOUSE_REPLICA_JOIN_ONLY` does this: an empty replica that boots
//!   first must not claim a database the root is about to register with its
//!   tables.
//! - A database Keeper knows and this node lacks is created here; its tables
//!   and their rows follow from the other replicas.
//!
//! Tables that are not `MergeTree` (`Log`, `Memory`, `Join`...) have no
//! replicated form: they keep their rows on the node that had them.

use crate::config::ReplicationConfig;
use crate::server_config::KEEPER_DATABASES;
use anyhow::{bail, Context, Result};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};

const CONVERT_FLAG: &str = "convert_to_replicated";
const SYSTEM_DATABASES: &[&str] = &["system", "information_schema", "INFORMATION_SCHEMA"];

/// A database name the wrapper will put in a Keeper path and in a query.
/// Anything else is left as it is.
pub fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub fn replicated_engine(database: &str) -> String {
    format!("Replicated('{KEEPER_DATABASES}/{database}', '{{shard}}', '{{replica}}')")
}

/// The UUID in the first line of a table's metadata file
/// (`ATTACH TABLE _ UUID '<uuid>'`).
fn table_uuid(metadata: &str) -> Option<&str> {
    let first = metadata.lines().next()?;
    let rest = first.split_once("UUID '")?.1;
    let uuid = rest.split_once('\'')?.0;
    (uuid.len() == 36 && uuid.chars().all(|c| c.is_ascii_hexdigit() || c == '-')).then_some(uuid)
}

/// The engine named on the `ENGINE = ` line of a metadata file.
fn engine(metadata: &str) -> Option<&str> {
    let line = metadata.lines().find(|l| l.starts_with("ENGINE = "))?;
    let name = line.trim_start_matches("ENGINE = ");
    Some(name.split(['(', ' ']).next().unwrap_or(name).trim())
}

fn needs_table_conversion(metadata: &str) -> bool {
    engine(metadata).is_some_and(|e| e.ends_with("MergeTree") && !e.starts_with("Replicated"))
}

/// Declare every user `Atomic` database under `data_dir` replicated and flag
/// its `MergeTree` tables for conversion. Returns the databases changed.
pub fn convert_offline(data_dir: &Path) -> Result<Vec<String>> {
    let metadata_dir = data_dir.join("metadata");
    let Ok(entries) = std::fs::read_dir(&metadata_dir) else {
        // A fresh volume: nothing to convert.
        return Ok(Vec::new());
    };
    let mut converted = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".sql"))
        else {
            continue;
        };
        if SYSTEM_DATABASES.contains(&name) {
            continue;
        }
        let Ok(database_sql) = std::fs::read_to_string(&path) else {
            continue;
        };
        if engine(&database_sql) != Some("Atomic") {
            continue;
        }
        if !is_plain_name(name) {
            warn!(database = name, "database name is not plain; left unreplicated");
            continue;
        }

        let flagged = flag_tables(data_dir, &metadata_dir.join(name))?;
        let rewritten = database_sql.replacen(
            "ENGINE = Atomic",
            &format!("ENGINE = {}", replicated_engine(name)),
            1,
        );
        let tmp = path.with_extension("sql.railway-tmp");
        std::fs::write(&tmp, rewritten)
            .with_context(|| format!("failed to write {}", tmp.display()))?;
        crate::tls::hand_to_server_user(&tmp, &[])?;
        std::fs::rename(&tmp, &path)
            .with_context(|| format!("failed to replace {}", path.display()))?;
        info!(database = name, tables = flagged, "database declared replicated");
        converted.push(name.to_string());
    }
    Ok(converted)
}

/// Flag the `MergeTree` tables of one database; returns how many.
fn flag_tables(data_dir: &Path, tables_dir: &Path) -> Result<usize> {
    let Ok(entries) = std::fs::read_dir(tables_dir) else {
        return Ok(0);
    };
    let mut flagged = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        let Ok(table_sql) = std::fs::read_to_string(&path) else {
            continue;
        };
        if !needs_table_conversion(&table_sql) {
            continue;
        }
        let Some(uuid) = table_uuid(&table_sql) else {
            warn!(table = %path.display(), "no UUID in the table metadata; left unreplicated");
            continue;
        };
        let table_dir = data_dir.join("store").join(&uuid[..3]).join(uuid);
        if !table_dir.is_dir() {
            warn!(table = %path.display(), "no data directory for the table; left unreplicated");
            continue;
        }
        let flag = table_dir.join(CONVERT_FLAG);
        std::fs::write(&flag, b"")
            .with_context(|| format!("failed to write {}", flag.display()))?;
        crate::tls::hand_to_server_user(&flag, &[])?;
        flagged += 1;
    }
    Ok(flagged)
}

/// A local database as the reconciler sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalDatabase {
    pub name: String,
    pub engine: String,
    pub tables: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Write this node's copy of the database into Keeper.
    Register(String),
    /// Create the database here, replicated (after dropping the empty
    /// non-replicated one of the same name, if any).
    Create { database: String, drop_first: bool },
}

/// What one pass does, from what this node has and what Keeper knows.
pub fn plan(
    local: &[LocalDatabase],
    in_keeper: &BTreeSet<String>,
    wanted: Option<&str>,
    join_only: bool,
) -> Vec<Action> {
    let mut actions = Vec::new();
    let find = |name: &str| local.iter().find(|d| d.name == name);

    if !join_only {
        for database in local {
            if database.engine == "Replicated" && !in_keeper.contains(&database.name) {
                actions.push(Action::Register(database.name.clone()));
            }
        }
    }

    // Databases to have here: every one Keeper knows, plus, on the node that
    // registers, the configured one and any empty non-replicated one.
    let mut to_have: BTreeSet<String> = in_keeper.clone();
    if !join_only {
        to_have.extend(wanted.map(str::to_string));
        to_have.extend(
            local
                .iter()
                .filter(|d| d.engine != "Replicated" && d.tables == 0)
                .map(|d| d.name.clone()),
        );
    }
    for database in to_have {
        if !is_plain_name(&database) {
            continue;
        }
        match find(&database) {
            None => actions.push(Action::Create { database, drop_first: false }),
            Some(existing) if existing.engine == "Replicated" => {}
            Some(existing) if existing.tables == 0 => {
                actions.push(Action::Create { database, drop_first: true })
            }
            // Tables in a non-replicated database of the same name: converted
            // by `convert_offline` on the next start, not while it is in use.
            Some(_) => {}
        }
    }
    actions
}

/// Shared with the health server.
#[derive(Default)]
pub struct ReplicationState {
    /// The configured database is here and replicated.
    pub joined: AtomicBool,
    /// No table is further behind than the configured delay.
    pub caught_up: AtomicBool,
}

impl ReplicationState {
    pub fn ready(&self) -> std::result::Result<(), &'static str> {
        if !self.joined.load(Ordering::Relaxed) {
            return Err("joining the cluster");
        }
        if !self.caught_up.load(Ordering::Relaxed) {
            return Err("replica is behind");
        }
        Ok(())
    }
}

pub struct Reconciler {
    config: ReplicationConfig,
    http_port: u16,
    client: reqwest::Client,
    state: Arc<ReplicationState>,
}

impl Reconciler {
    pub fn new(config: ReplicationConfig, http_port: u16, state: Arc<ReplicationState>) -> Self {
        Self {
            config,
            http_port,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .build()
                .expect("a plain HTTP client always builds"),
            state,
        }
    }

    async fn query(&self, sql: &str) -> Result<String> {
        let url = format!("http://127.0.0.1:{}/?database=system", self.http_port);
        let response = self
            .client
            .post(url)
            .header("X-ClickHouse-User", &self.config.user)
            .header("X-ClickHouse-Key", &self.config.password)
            .body(sql.to_string())
            .send()
            .await
            .context("the server did not answer")?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("{}", body.lines().next().unwrap_or("query failed"));
        }
        Ok(body)
    }

    async fn local_databases(&self) -> Result<Vec<LocalDatabase>> {
        let excluded = SYSTEM_DATABASES
            .iter()
            .map(|d| format!("'{d}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let body = self
            .query(&format!(
                "SELECT d.name, d.engine, countIf(t.name != '') \
                 FROM system.databases AS d LEFT JOIN system.tables AS t ON t.database = d.name \
                 WHERE d.name NOT IN ({excluded}) GROUP BY d.name, d.engine FORMAT TSV"
            ))
            .await?;
        Ok(body
            .lines()
            .filter_map(|line| {
                let mut fields = line.split('\t');
                Some(LocalDatabase {
                    name: fields.next()?.to_string(),
                    engine: fields.next()?.to_string(),
                    tables: fields.next()?.parse().ok()?,
                })
            })
            .collect())
    }

    /// Children of a Keeper path that exists. An error means Keeper did not
    /// answer, or the path is missing.
    async fn keeper_children(&self, path: &str) -> Result<BTreeSet<String>> {
        let body = self
            .query(&format!(
                "SELECT name FROM system.zookeeper WHERE path = '{path}' FORMAT TSV"
            ))
            .await?;
        Ok(body.lines().map(str::to_string).collect())
    }

    /// The replicated databases Keeper knows. Walks down from the root:
    /// listing a path that does not exist yet is an error, and "nothing
    /// registered yet" must not look like "Keeper did not answer".
    async fn databases_in_keeper(&self) -> Result<BTreeSet<String>> {
        let mut path = String::new();
        for segment in KEEPER_DATABASES.trim_start_matches('/').split('/') {
            let parent = if path.is_empty() { "/" } else { path.as_str() };
            if !self.keeper_children(parent).await?.contains(segment) {
                return Ok(BTreeSet::new());
            }
            path = format!("{path}/{segment}");
        }
        self.keeper_children(&path).await
    }

    async fn apply(&self, action: &Action) -> Result<()> {
        match action {
            Action::Register(database) => {
                info!(database, "registering the database in Keeper");
                self.query(&format!("SYSTEM RESTORE DATABASE REPLICA `{database}`"))
                    .await?;
            }
            Action::Create { database, drop_first } => {
                info!(database, "creating the replicated database");
                if *drop_first {
                    self.query(&format!("DROP DATABASE IF EXISTS `{database}` SYNC"))
                        .await?;
                }
                self.query(&format!(
                    "CREATE DATABASE IF NOT EXISTS `{database}` ENGINE = {}",
                    replicated_engine(database)
                ))
                .await?;
            }
        }
        Ok(())
    }

    async fn pass(&self) -> Result<()> {
        let local = self.local_databases().await?;
        let in_keeper = self.databases_in_keeper().await?;
        let actions = plan(
            &local,
            &in_keeper,
            self.config.database.as_deref(),
            self.config.join_only,
        );
        for action in &actions {
            self.apply(action).await?;
        }

        let local = if actions.is_empty() { local } else { self.local_databases().await? };
        let joined = match self.config.database.as_deref() {
            Some(wanted) => local.iter().any(|d| d.name == wanted && d.engine == "Replicated"),
            None => true,
        };
        self.state.joined.store(joined, Ordering::Relaxed);

        let delay: u64 = self
            .query("SELECT max(absolute_delay) FROM system.replicas")
            .await?
            .trim()
            .parse()
            .unwrap_or(0);
        self.state
            .caught_up
            .store(delay <= self.config.max_delay_secs, Ordering::Relaxed);
        Ok(())
    }

    /// Run for the life of the container. Quick while the node is joining,
    /// then slow: later passes only pick up databases created elsewhere and
    /// refresh the delay.
    pub async fn run_forever(self) {
        let mut failures = 0u32;
        loop {
            match self.pass().await {
                Ok(()) => failures = 0,
                Err(e) => {
                    failures += 1;
                    // The server takes a moment to answer after it starts, and
                    // Keeper may still be electing: quiet at first.
                    if failures == 10 || failures.is_multiple_of(60) {
                        error!(error = %format!("{e:#}"), "replication pass keeps failing");
                    }
                }
            }
            let ready = self.state.ready().is_ok();
            tokio::time::sleep(Duration::from_secs(if ready { 15 } else { 2 })).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(name: &str, engine: &str, tables: u64) -> LocalDatabase {
        LocalDatabase { name: name.into(), engine: engine.into(), tables }
    }

    fn keeper(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    const TABLE: &str = "ATTACH TABLE _ UUID '3882fe35-3115-4cc7-abff-826077fd6958'\n(\n    `id` UInt64\n)\nENGINE = ReplacingMergeTree\nORDER BY id\n";

    #[test]
    fn metadata_gives_the_uuid_and_the_engine() {
        assert_eq!(table_uuid(TABLE), Some("3882fe35-3115-4cc7-abff-826077fd6958"));
        assert_eq!(engine(TABLE), Some("ReplacingMergeTree"));
        assert_eq!(engine("ATTACH DATABASE _ UUID 'x'\nENGINE = Atomic\n"), Some("Atomic"));
        assert_eq!(engine("ENGINE = MergeTree()\nORDER BY x"), Some("MergeTree"));
    }

    #[test]
    fn only_unreplicated_merge_tree_tables_are_converted() {
        assert!(needs_table_conversion(TABLE));
        assert!(needs_table_conversion("ENGINE = MergeTree\n"));
        assert!(!needs_table_conversion("ENGINE = ReplicatedMergeTree\n"));
        assert!(!needs_table_conversion("ENGINE = Log\n"));
        assert!(!needs_table_conversion("AS SELECT 1\n"));
    }

    #[test]
    fn a_standalone_volume_is_declared_replicated_and_its_tables_flagged() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let uuid = "3882fe35-3115-4cc7-abff-826077fd6958";
        std::fs::create_dir_all(data.join("metadata/app")).unwrap();
        std::fs::create_dir_all(data.join("metadata/system")).unwrap();
        std::fs::create_dir_all(data.join("store/388").join(uuid)).unwrap();
        let atomic = "ATTACH DATABASE _ UUID 'a550663f-5c5c-4d86-8270-306ea676d8c9'\nENGINE = Atomic\n";
        std::fs::write(data.join("metadata/app.sql"), atomic).unwrap();
        std::fs::write(data.join("metadata/system.sql"), atomic).unwrap();
        std::fs::write(data.join("metadata/my%2Ddb.sql"), atomic).unwrap();
        std::fs::write(data.join("metadata/app/events.sql"), TABLE).unwrap();
        std::fs::write(data.join("metadata/app/small.sql"), "ATTACH TABLE _ UUID 'x'\nENGINE = Log\n").unwrap();

        assert_eq!(convert_offline(data).unwrap(), vec!["app"]);

        let app = std::fs::read_to_string(data.join("metadata/app.sql")).unwrap();
        assert!(app.contains("UUID 'a550663f-5c5c-4d86-8270-306ea676d8c9'"));
        assert!(app.contains(
            "ENGINE = Replicated('/clickhouse/databases/app', '{shard}', '{replica}')"
        ));
        assert!(data.join("store/388").join(uuid).join(CONVERT_FLAG).exists());
        for untouched in ["system.sql", "my%2Ddb.sql"] {
            let sql = std::fs::read_to_string(data.join("metadata").join(untouched)).unwrap();
            assert_eq!(sql, atomic);
        }
        // A second start finds nothing left to do.
        assert!(convert_offline(data).unwrap().is_empty());
    }

    #[test]
    fn the_registering_node_registers_and_creates() {
        let local = [db("app", "Replicated", 3), db("default", "Atomic", 0)];
        assert_eq!(
            plan(&local, &keeper(&[]), Some("railway"), false),
            vec![
                Action::Register("app".into()),
                Action::Create { database: "default".into(), drop_first: true },
                Action::Create { database: "railway".into(), drop_first: false },
            ]
        );
    }

    #[test]
    fn a_join_only_replica_waits_for_keeper() {
        let local = [db("default", "Atomic", 0)];
        assert!(plan(&local, &keeper(&[]), Some("railway"), true).is_empty());
        assert_eq!(
            plan(&local, &keeper(&["default", "railway"]), Some("railway"), true),
            vec![
                Action::Create { database: "default".into(), drop_first: true },
                Action::Create { database: "railway".into(), drop_first: false },
            ]
        );
    }

    #[test]
    fn nothing_is_done_once_every_database_is_replicated_here() {
        let local = [db("default", "Replicated", 0), db("railway", "Replicated", 4)];
        let known = keeper(&["default", "railway"]);
        assert!(plan(&local, &known, Some("railway"), false).is_empty());
        assert!(plan(&local, &known, Some("railway"), true).is_empty());
    }

    #[test]
    fn a_database_with_tables_is_never_dropped() {
        let local = [db("legacy", "Atomic", 2)];
        assert!(plan(&local, &keeper(&["legacy"]), None, false).is_empty());
        assert!(plan(&local, &keeper(&["legacy"]), None, true).is_empty());
    }
}
