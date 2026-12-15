//! Registering a database in Keeper on a server before 25.8.
//!
//! From 25.8 one statement does it, `SYSTEM RESTORE DATABASE REPLICA`. An
//! older server has none: it starts with a `Replicated` database Keeper has
//! never seen, lays the database's path out there, finds no replica of its
//! own under it and leaves the database read-only until the next start
//! ("its replica does not exist in ZooKeeper").
//!
//! The wrapper writes what is missing, through the server
//! (`INSERT INTO system.zookeeper`, so with the server's own Keeper session
//! and identity), and restarts the server:
//!
//! - **The table definitions**, under `<database>/metadata`: each table's
//!   metadata file from the volume, byte for byte, under the file's own name.
//!   At its next start the server compares the two and keeps every table
//!   whose file is what Keeper holds; a table that differs it would set aside
//!   in another database. So every definition is read back and compared
//!   before the replica is registered, and none is taken while the server may
//!   still rewrite it (a table conversion in flight).
//! - **This replica**, under `<database>/replicas`: the three nodes the server
//!   writes for a new one, with the host id it will look for
//!   (host_name.rs keeps it the same across deploys).
//!
//! The server takes it from there: it starts as a new replica, finds its
//! tables are the ones Keeper lists, and the database is writable.
//!
//! Writing to Keeper through the server is off by default
//! (`allow_zookeeper_write`). The wrapper turns it on only for a start that
//! has a database to register, told by a file on the volume.

use crate::client::Client;
use crate::conversion::{literal, table_dir, CONVERT_FLAG};
use crate::replication::{is_plain_name, needs_table_conversion, replicated_engine, table_uuid};
use crate::server_config::KEEPER_DATABASES;
use anyhow::{bail, Context, Result};
use std::collections::BTreeSet;
use std::path::Path;

/// The first release with `SYSTEM RESTORE DATABASE REPLICA`, and the first
/// that takes a replica registered from another hostname as its own.
const FIRST_RELEASE_THAT_REGISTERS: (u32, u32) = (25, 8);
const PENDING_MARK: &str = "railway-registration-pending";

/// Whether the server registers a database itself. A release that cannot be
/// read is taken for a current one.
pub fn by_the_server(release: Option<(u32, u32)>) -> bool {
    release.is_none_or(|release| release >= FIRST_RELEASE_THAT_REGISTERS)
}

/// Whether this start has a database to register by hand.
pub fn is_pending(data_dir: &Path) -> bool {
    data_dir.join(PENDING_MARK).exists()
}

pub fn mark_pending(data_dir: &Path) -> Result<()> {
    let path = data_dir.join(PENDING_MARK);
    std::fs::write(&path, b"").with_context(|| format!("failed to write {}", path.display()))
}

pub fn clear_pending(data_dir: &Path) -> Result<()> {
    let path = data_dir.join(PENDING_MARK);
    match std::fs::remove_file(&path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(e).with_context(|| format!("failed to remove {}", path.display()))
        }
        _ => Ok(()),
    }
}

/// ClickHouse's `escapeForFileName`: what is not a letter, a digit or `_`
/// becomes `%XX`.
pub(crate) fn escape_for_file_name(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// What the server writes under a replica it registers, and looks for at
/// every start after.
fn host_id(own_name: &str, native_port: &str, database_uuid: &str) -> String {
    format!("{}:{native_port}:{database_uuid}", escape_for_file_name(own_name))
}

/// The table definitions of one database on the volume: file name without
/// `.sql` (the name Keeper lists the table under) and content.
fn definitions(data_dir: &Path, database: &str) -> Result<Vec<(String, String)>> {
    let dir = data_dir.join("metadata").join(database);
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(&dir) else {
        // A database with no directory yet has no table.
        return Ok(found);
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        let Some(name) = path.file_stem().and_then(|n| n.to_str()) else {
            bail!("a table file of {database} has a name that is not text");
        };
        let sql = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        found.push((name.to_string(), sql));
    }
    found.sort();
    Ok(found)
}

/// Whether the server may still rewrite one of these definitions: a table
/// flagged for conversion whose engine is not the replicated one yet.
fn awaits_conversion(data_dir: &Path, definitions: &[(String, String)]) -> bool {
    definitions.iter().any(|(_, sql)| {
        needs_table_conversion(sql)
            && table_uuid(sql).is_some_and(|uuid| table_dir(data_dir, uuid).join(CONVERT_FLAG).exists())
    })
}

/// The database as the wrapper declared it (replication.rs): the only kind
/// it registers. One the user declared at another path is theirs.
fn is_declared_by_the_wrapper(data_dir: &Path, database: &str) -> bool {
    std::fs::read_to_string(data_dir.join("metadata").join(format!("{database}.sql")))
        .is_ok_and(|sql| sql.lines().any(|line| line == format!("ENGINE = {}", replicated_engine(database))))
}

pub(crate) async fn children(client: &Client, path: &str) -> Result<BTreeSet<String>> {
    let body = client
        .query(&format!("SELECT name FROM system.zookeeper WHERE path = {} FORMAT TSVRaw", literal(path)))
        .await?;
    Ok(body.lines().map(str::to_string).collect())
}

pub(crate) async fn value(client: &Client, path: &str, name: &str) -> Result<String> {
    client
        .query(&format!(
            "SELECT value FROM system.zookeeper WHERE path = {} AND name = {} FORMAT RawBLOB",
            literal(path),
            literal(name)
        ))
        .await
}

pub(crate) async fn create(client: &Client, nodes: &[(&str, &str, &str)]) -> Result<()> {
    let rows: Vec<String> = nodes
        .iter()
        .map(|(path, name, value)| format!("({}, {}, {})", literal(name), literal(path), literal(value)))
        .collect();
    client
        .query(&format!("INSERT INTO system.zookeeper (name, path, value) VALUES {}", rows.join(", ")))
        .await
        .map(|_| ())
}

async fn one_line(client: &Client, sql: &str) -> Result<String> {
    Ok(client.query(sql).await?.trim_end_matches('\n').to_string())
}

/// Write one database's table definitions and this replica into Keeper.
/// Nothing is written twice: called again after a stop halfway, it adds what
/// is missing. An error leaves the replica unregistered, to be tried again.
pub async fn register(client: &Client, data_dir: &Path, database: &str, own_name: &str) -> Result<()> {
    if !is_plain_name(database) || !is_declared_by_the_wrapper(data_dir, database) {
        bail!("{database} was not declared replicated by the wrapper");
    }
    let definitions = definitions(data_dir, database)?;
    if awaits_conversion(data_dir, &definitions) {
        bail!("a table of {database} is still to be converted");
    }

    let path = format!("{KEEPER_DATABASES}/{database}");
    let layout = children(client, &path).await?;
    if !["metadata", "replicas", "max_log_ptr"].iter().all(|node| layout.contains(*node)) {
        bail!("the server has not laid {database} out in Keeper yet");
    }

    let metadata = format!("{path}/metadata");
    let listed = children(client, &metadata).await?;
    let on_volume: BTreeSet<&str> = definitions.iter().map(|(name, _)| name.as_str()).collect();
    if let Some(unknown) = listed.iter().find(|name| !on_volume.contains(name.as_str())) {
        bail!("Keeper lists a table of {database} this volume does not have ({unknown})");
    }
    for (name, sql) in &definitions {
        if !listed.contains(name) {
            create(client, &[(&metadata, name, sql)]).await?;
        }
        if value(client, &metadata, name).await? != *sql {
            bail!("the definition of {database}.{name} in Keeper is not the one on the volume");
        }
    }

    // What the server reads at its next start, asked of the server itself.
    let name = one_line(client, "SELECT fqdn() FORMAT TSVRaw").await?;
    if name != own_name {
        bail!(
            "the server takes {name} for its own name, not {own_name}: \
             a replica registered now would be refused after the next deploy"
        );
    }
    let port = one_line(client, "SELECT tcpPort() FORMAT TSVRaw").await?;
    let uuid = one_line(
        client,
        &format!("SELECT uuid FROM system.databases WHERE name = {} FORMAT TSVRaw", literal(database)),
    )
    .await?;
    let replica = one_line(client, "SELECT concat(getMacro('shard'), '|', getMacro('replica')) FORMAT TSVRaw").await?;
    if uuid.len() != 36 || port.parse::<u16>().is_err() || replica.len() < 3 {
        bail!("unexpected answer from the server about {database}");
    }
    let host_id = host_id(&name, &port, &uuid);

    let replicas = format!("{path}/replicas");
    let own = format!("{replicas}/{replica}");
    if !children(client, &replicas).await?.contains(&replica) {
        // One request: the replica is there with its two nodes, or not at all.
        create(
            client,
            &[(&replicas, &replica, &host_id), (&own, "log_ptr", "0"), (&own, "digest", "0")],
        )
        .await?;
        return Ok(());
    }
    if value(client, &replicas, &replica).await? != host_id {
        bail!("another host is registered as this replica of {database}");
    }
    let nodes = children(client, &own).await?;
    for node in ["log_ptr", "digest"] {
        if !nodes.contains(node) {
            create(client, &[(&own, node, "0")]).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_release_from_25_8_registers_a_database_itself() {
        assert!(!by_the_server(Some((24, 8))));
        assert!(!by_the_server(Some((25, 7))));
        assert!(by_the_server(Some((25, 8))));
        assert!(by_the_server(Some((26, 1))));
        assert!(by_the_server(None));
    }

    #[test]
    fn the_host_id_is_the_one_the_server_writes() {
        // Read from Keeper on 24.8, for a replica named ch24-b.
        assert_eq!(
            host_id("ch24-b", "9000", "998b0e55-0ca0-425d-8e96-57f4a7303d80"),
            "ch24%2Db:9000:998b0e55-0ca0-425d-8e96-57f4a7303d80"
        );
        assert_eq!(
            host_id("clickhouse.railway.internal", "9000", "u"),
            "clickhouse%2Erailway%2Einternal:9000:u"
        );
    }

    #[test]
    fn the_mark_says_whether_a_start_has_a_database_to_register() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!is_pending(dir.path()));
        mark_pending(dir.path()).unwrap();
        assert!(is_pending(dir.path()));
        clear_pending(dir.path()).unwrap();
        clear_pending(dir.path()).unwrap();
        assert!(!is_pending(dir.path()));
    }

    const UUID: &str = "3882fe35-3115-4cc7-abff-826077fd6958";

    fn volume() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::create_dir_all(data.join("metadata/app")).unwrap();
        std::fs::create_dir_all(table_dir(data, UUID)).unwrap();
        std::fs::write(
            data.join("metadata/app.sql"),
            format!("ATTACH DATABASE _ UUID 'a'\nENGINE = {}\n", replicated_engine("app")),
        )
        .unwrap();
        std::fs::write(
            data.join("metadata/app/events.sql"),
            format!("ATTACH TABLE _ UUID '{UUID}'\n(\n    `id` UInt64\n)\nENGINE = MergeTree\nORDER BY id\n"),
        )
        .unwrap();
        std::fs::write(data.join("metadata/app/odd%2Dname.sql"), "ATTACH VIEW _ UUID 'b'\nAS SELECT 1\n").unwrap();
        std::fs::write(data.join("metadata/app/events.sql.tmp"), "half written").unwrap();
        dir
    }

    #[test]
    fn the_definitions_are_the_table_files_under_their_own_names() {
        let dir = volume();
        let found = definitions(dir.path(), "app").unwrap();
        assert_eq!(found.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["events", "odd%2Dname"]);
        assert!(found[0].1.starts_with("ATTACH TABLE _ UUID"));
        assert!(definitions(dir.path(), "absent").unwrap().is_empty());
    }

    #[test]
    fn a_definition_is_not_taken_while_the_server_may_rewrite_it() {
        let dir = volume();
        let found = definitions(dir.path(), "app").unwrap();
        // Plain and not flagged: it stays plain.
        assert!(!awaits_conversion(dir.path(), &found));
        std::fs::write(table_dir(dir.path(), UUID).join(CONVERT_FLAG), b"").unwrap();
        assert!(awaits_conversion(dir.path(), &found));
        // Rewritten by the server, flag not removed yet: final.
        let replicated = found[0].1.replace("ENGINE = MergeTree", "ENGINE = ReplicatedMergeTree('/p', '{replica}')");
        assert!(!awaits_conversion(dir.path(), &[("events".into(), replicated)]));
    }

    #[test]
    fn only_a_database_the_wrapper_declared_is_registered() {
        let dir = volume();
        assert!(is_declared_by_the_wrapper(dir.path(), "app"));
        std::fs::write(
            dir.path().join("metadata/app.sql"),
            "ATTACH DATABASE _ UUID 'a'\nENGINE = Replicated('/mine/app', 's', 'r')\n",
        )
        .unwrap();
        assert!(!is_declared_by_the_wrapper(dir.path(), "app"));
        assert!(!is_declared_by_the_wrapper(dir.path(), "absent"));
    }
}
