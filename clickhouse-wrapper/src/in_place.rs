//! Making a database created after the cluster exists a replicated one,
//! while the server runs.
//!
//! `CREATE DATABASE` makes an `Atomic` database on the replica that received
//! the statement, and upstream has no setting that makes it anything else. On
//! a cluster that database, and every table put in it, is on one replica: the
//! edge moves to another one and the database is not there.
//!
//! At a start, replication.rs converts such a database before the server
//! loads it. This is the same conversion without the start, for a database
//! that is still small:
//!
//! 1. `DETACH DATABASE`: the server lets go of the files, the rows stay.
//! 2. The files are rewritten the way `convert_offline` rewrites them for a
//!    server without the conversion flag: the database is declared
//!    `Replicated`, every `MergeTree` table gets its replicated engine, and
//!    each table is recorded first (conversion.rs).
//! 3. `ATTACH DATABASE`. If the server refuses the new files, the old ones go
//!    back and the database is attached as it was.
//! 4. The reconciler registers the database in Keeper and conversion.rs
//!    registers its tables, as after a start. The other replicas then create
//!    it and fetch its rows.
//!
//! Between 1 and 3 the database does not exist on this replica (two seconds
//! for a small one), and until 4 is over its tables are read-only. So the
//! wrapper waits for a database nothing has written to since its last look,
//! and leaves one with many parts for the next start, where the edge keeps
//! clients away meanwhile.
//!
//! A name stays in a file on the volume from before step 1 until step 4 is
//! over. It is what lets a replica other than the first register a database:
//! one it made itself, never one the first replica is about to bring.
//!
//! Only on a server that registers a database itself (from 25.8).

use crate::conversion;
use crate::replication::{engine, replace_file, replicated_engine, replicated_table, table_uuid};
use anyhow::{bail, Context, Result};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use tracing::warn;

const PENDING_FILE: &str = "railway-in-place-pending";

/// More parts than this and the database waits for the next start: each one
/// is moved out of the table and attached again while clients read it.
pub const MOST_PARTS: u64 = 100;

/// The databases this replica is converting, or has converted and not yet
/// seen whole.
pub fn pending(data_dir: &Path) -> BTreeSet<String> {
    std::fs::read_to_string(data_dir.join(PENDING_FILE))
        .unwrap_or_default()
        .lines()
        .filter(|name| crate::replication::is_plain_name(name))
        .map(str::to_string)
        .collect()
}

fn write_pending(data_dir: &Path, names: &BTreeSet<String>) -> Result<()> {
    let path = data_dir.join(PENDING_FILE);
    if names.is_empty() {
        return match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(e).with_context(|| format!("failed to remove {}", path.display()))
            }
            _ => Ok(()),
        };
    }
    let tmp = data_dir.join(format!("{PENDING_FILE}.tmp"));
    let content: String = names.iter().map(|name| format!("{name}\n")).collect();
    std::fs::write(&tmp, content).with_context(|| format!("failed to write {}", tmp.display()))?;
    std::fs::rename(&tmp, &path).with_context(|| format!("failed to replace {}", path.display()))
}

pub fn mark(data_dir: &Path, database: &str) -> Result<()> {
    let mut names = pending(data_dir);
    names.insert(database.to_string());
    write_pending(data_dir, &names)
}

pub fn clear(data_dir: &Path, database: &str) -> Result<()> {
    let mut names = pending(data_dir);
    if names.remove(database) {
        write_pending(data_dir, &names)?;
    }
    Ok(())
}

/// Whether the volume still declares the database, loaded or not.
pub fn is_declared(data_dir: &Path, database: &str) -> bool {
    data_dir.join("metadata").join(format!("{database}.sql")).is_file()
}

/// Rewrite the files of a detached `Atomic` database as a replicated one.
/// Every file is pushed onto `undo` with what it held, before it is
/// replaced: on an error, what was already written is there to put back.
/// Returns how many tables were given a replicated engine.
pub fn rewrite(data_dir: &Path, database: &str, undo: &mut Vec<(PathBuf, String)>) -> Result<usize> {
    let metadata_dir = data_dir.join("metadata");
    let file = metadata_dir.join(format!("{database}.sql"));
    let database_sql =
        std::fs::read_to_string(&file).with_context(|| format!("failed to read {}", file.display()))?;
    if engine(&database_sql) != Some("Atomic") {
        bail!("{database} is not an Atomic database on the volume");
    }

    let mut tables = 0;
    // A database that never had a table has no directory for them yet.
    let entries = std::fs::read_dir(metadata_dir.join(database)).into_iter().flatten();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        let Ok(table_sql) = std::fs::read_to_string(&path) else {
            continue;
        };
        let replicated = match replicated_table(&table_sql) {
            Ok(Some(replicated)) => replicated,
            Ok(None) => continue,
            Err(e) => {
                warn!(table = %path.display(), error = %format!("{e:#}"), "left unreplicated");
                continue;
            }
        };
        let Some(uuid) = table_uuid(&table_sql) else {
            warn!(table = %path.display(), "no UUID in the table metadata; left unreplicated");
            continue;
        };
        if !conversion::table_dir(data_dir, uuid).is_dir() {
            warn!(table = %path.display(), "no data directory for the table; left unreplicated");
            continue;
        }
        // Recorded first: a stop before the table reaches Keeper is finished
        // at the next start (conversion.rs).
        conversion::note(data_dir, uuid)?;
        undo.push((path.clone(), table_sql));
        replace_file(&path, &replicated)?;
        tables += 1;
    }

    let replicated = database_sql.replacen("ENGINE = Atomic", &format!("ENGINE = {}", replicated_engine(database)), 1);
    undo.push((file.clone(), database_sql));
    replace_file(&file, &replicated)?;
    Ok(tables)
}

/// Put back what `rewrite` replaced, last file first.
pub fn roll_back(undo: &[(PathBuf, String)]) -> Result<()> {
    for (path, content) in undo.iter().rev() {
        replace_file(path, content)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ATOMIC: &str = "ATTACH DATABASE _ UUID 'a550663f-5c5c-4d86-8270-306ea676d8c9'\nENGINE = Atomic\n";
    const UUID: &str = "3882fe35-3115-4cc7-abff-826077fd6958";

    fn volume() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::create_dir_all(data.join("metadata/later")).unwrap();
        std::fs::create_dir_all(data.join("store/388").join(UUID)).unwrap();
        std::fs::write(data.join("metadata/later.sql"), ATOMIC).unwrap();
        std::fs::write(
            data.join("metadata/later/events.sql"),
            format!("ATTACH TABLE _ UUID '{UUID}'\n(\n    `id` UInt64\n)\nENGINE = MergeTree\nORDER BY id\n"),
        )
        .unwrap();
        std::fs::write(data.join("metadata/later/notes.sql"), "ATTACH TABLE _ UUID 'x'\n(\n    `x` UInt8\n)\nENGINE = Log\n").unwrap();
        dir
    }

    fn read(data: &Path, file: &str) -> String {
        std::fs::read_to_string(data.join("metadata").join(file)).unwrap()
    }

    #[test]
    fn the_names_being_converted_survive_a_restart_and_leave_one_by_one() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        assert!(pending(data).is_empty());
        mark(data, "later").unwrap();
        mark(data, "other").unwrap();
        mark(data, "later").unwrap();
        assert_eq!(pending(data).into_iter().collect::<Vec<_>>(), ["later", "other"]);
        clear(data, "later").unwrap();
        clear(data, "never_there").unwrap();
        assert_eq!(pending(data).into_iter().collect::<Vec<_>>(), ["other"]);
        clear(data, "other").unwrap();
        assert!(!data.join(PENDING_FILE).exists());
    }

    #[test]
    fn a_detached_database_is_declared_replicated_with_its_merge_tree_tables() {
        let dir = volume();
        let data = dir.path();
        let mut undo = Vec::new();

        assert_eq!(rewrite(data, "later", &mut undo).unwrap(), 1);

        assert!(read(data, "later.sql").contains("ENGINE = Replicated('/clickhouse/databases/later', '{shard}', '{replica}')"));
        assert!(read(data, "later/events.sql")
            .contains("ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')\n"));
        assert!(read(data, "later/notes.sql").contains("ENGINE = Log"));
        // The table is on record before its file changes.
        assert_eq!(conversion::read(data).into_iter().map(|p| p.uuid).collect::<Vec<_>>(), [UUID]);
        assert!(is_declared(data, "later"));
        assert!(!is_declared(data, "gone"));
    }

    #[test]
    fn a_database_that_never_had_a_table_is_declared_replicated_too() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::create_dir_all(data.join("metadata")).unwrap();
        std::fs::write(data.join("metadata/empty.sql"), ATOMIC).unwrap();
        let mut undo = Vec::new();

        assert_eq!(rewrite(data, "empty", &mut undo).unwrap(), 0);

        assert!(read(data, "empty.sql").contains("ENGINE = Replicated('/clickhouse/databases/empty'"));
        assert_eq!(undo.len(), 1);
    }

    #[test]
    fn what_the_server_refuses_is_put_back_as_it_was() {
        let dir = volume();
        let data = dir.path();
        let events = read(data, "later/events.sql");
        let mut undo = Vec::new();
        rewrite(data, "later", &mut undo).unwrap();

        roll_back(&undo).unwrap();

        assert_eq!(read(data, "later.sql"), ATOMIC);
        assert_eq!(read(data, "later/events.sql"), events);
    }

    #[test]
    fn a_database_that_is_not_atomic_on_the_volume_is_refused_untouched() {
        let dir = volume();
        let data = dir.path();
        let replicated = ATOMIC.replace("Atomic", "Replicated('/clickhouse/databases/later', '{shard}', '{replica}')");
        std::fs::write(data.join("metadata/later.sql"), &replicated).unwrap();
        let events = read(data, "later/events.sql");
        let mut undo = Vec::new();

        assert!(rewrite(data, "later", &mut undo).is_err());

        assert!(undo.is_empty());
        assert_eq!(read(data, "later.sql"), replicated);
        assert_eq!(read(data, "later/events.sql"), events);
    }
}
