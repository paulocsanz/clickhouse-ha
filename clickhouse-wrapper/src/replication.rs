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
//! The flag came with 24.2. On an older server the wrapper makes the edit the
//! flag asks the server for: the table's `ENGINE` line gets the `Replicated`
//! prefix and the default Keeper path and replica name. The server then loads
//! a replicated table Keeper has never seen, read-only, and `conversion.rs`
//! registers it with `SYSTEM RESTORE REPLICA`, the statement the server's own
//! conversion ends with.
//!
//! **Once the server answers** (`Reconciler`), through queries:
//!
//! - A local replicated database that Keeper does not know is registered
//!   there: by the server from 25.8 (`SYSTEM RESTORE DATABASE REPLICA`), by
//!   the wrapper before, which then starts the server again
//!   (registration.rs). Only the node without `CLICKHOUSE_REPLICA_JOIN_ONLY`
//!   does this: an empty replica that boots first must not claim a database
//!   the root is about to register with its tables.
//! - A database Keeper knows and this node lacks is created here; its tables
//!   and their rows follow from the other replicas. Not one this node had
//!   and dropped (`dropped_here`), and one it never had only once a replica
//!   that is up has held it for a while (`not_yet`).
//!
//! The server does not resume a table conversion it is stopped in the middle
//! of; `conversion.rs` records the tables flagged here and finishes them.
//!
//! Tables that are not `MergeTree` (`Log`, `Memory`, `Join`...) have no
//! replicated form: they keep their rows on the node that had them.
//!
//! **The way back** (`revert_offline`), before the server starts with
//! replication off: a `Replicated` database cannot load without Keeper, so
//! every one on the volume is declared `Atomic` again and its `Replicated*`
//! tables get their plain engine back. The parts on disk are the same for
//! both engines; only the metadata files change. This node keeps what it
//! held: rows another replica had not yet sent it are not here. A table
//! dropped in the last minutes still has its metadata, in `metadata_dropped`,
//! and gets its plain engine back the same way, so the server can load it and
//! finish the drop.

use crate::client::Client;
use crate::config::ReplicationConfig;
use crate::conversion::{self, CONVERT_FLAG};
use crate::in_place;
use crate::registration;
use crate::server_config::KEEPER_DATABASES;
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing::{debug, error, info, warn};

const SYSTEM_DATABASES: &[&str] = &["system", "information_schema", "INFORMATION_SCHEMA"];

/// A database name the wrapper will put in a Keeper path and in a query.
/// Anything else is left as it is.
pub fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The one shard every replica is in (the `shard` macro, server_config.rs).
const SHARD: &str = "1";

/// Under what name Keeper lists a replica of a database: `<shard>|<replica>`.
fn database_replica(replica: &str) -> String {
    format!("{SHARD}|{replica}")
}

/// A string literal at the start of `text`: what it holds, and what follows
/// its closing quote.
fn take_literal(text: &str) -> Option<(String, &str)> {
    let rest = skip_literal(text)?;
    let inside = &text[1..text.len() - rest.len() - 1];
    let mut value = String::with_capacity(inside.len());
    let mut chars = inside.chars();
    while let Some(c) = chars.next() {
        value.push(if c == '\\' { chars.next()? } else { c });
    }
    Some((value, rest))
}

/// A table's name from the name Keeper lists its definition under, which is
/// the name of its metadata file (`%2E` for a dot).
fn unescape_file_name(name: &str) -> String {
    let bytes = name.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = (bytes[i] == b'%')
            .then(|| name.get(i + 1..i + 3))
            .flatten()
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match hex {
            Some(byte) => {
                out.push(byte);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Where a replicated table keeps its replicas in Keeper, and under what
/// name this server's is listed there, read from the definition Keeper holds
/// for the table: the path and the name written in it, or the server's
/// defaults, with the macros filled in. `None` for a table that is not
/// replicated, and for one whose path has a macro this server does not
/// declare.
fn table_registration(
    database: &str,
    listed_as: &str,
    definition: &str,
    macros: &[(String, String)],
) -> Option<(String, String)> {
    if is_materialized_view(definition) {
        return None;
    }
    let line = definition.lines().find(|l| l.starts_with("ENGINE = Replicated"))?;
    let written = line.split_once('(').and_then(|(_, arguments)| {
        let (path, rest) = take_literal(arguments)?;
        let (replica, _) = take_literal(rest.strip_prefix(", ")?)?;
        Some((path, replica))
    });
    let (path, replica) =
        written.unwrap_or_else(|| ("/clickhouse/tables/{uuid}/{shard}".to_string(), "{replica}".to_string()));
    let table = unescape_file_name(listed_as);
    let fill = |text: String| {
        let mut text = text
            .replace("{uuid}", table_uuid(definition).unwrap_or("{uuid}"))
            .replace("{database}", database)
            .replace("{table}", &table);
        for (name, value) in macros {
            text = text.replace(&format!("{{{name}}}"), value);
        }
        (!text.contains('{')).then_some(text)
    };
    Some((format!("{}/replicas", fill(path)?.trim_end_matches('/')), fill(replica)?))
}

pub fn replicated_engine(database: &str) -> String {
    format!("Replicated('{KEEPER_DATABASES}/{database}', '{{shard}}', '{{replica}}')")
}

/// The UUID in the first line of a table's metadata file
/// (`ATTACH TABLE _ UUID '<uuid>'`).
pub fn table_uuid(metadata: &str) -> Option<&str> {
    let first = metadata.lines().next()?;
    let rest = first.split_once("UUID '")?.1;
    let uuid = rest.split_once('\'')?.0;
    (uuid.len() == 36 && uuid.chars().all(|c| c.is_ascii_hexdigit() || c == '-')).then_some(uuid)
}

/// The engine named on the `ENGINE = ` line of a metadata file.
pub(crate) fn engine(metadata: &str) -> Option<&str> {
    let line = metadata.lines().find(|l| l.starts_with("ENGINE = "))?;
    let name = line.trim_start_matches("ENGINE = ");
    Some(name.split(['(', ' ']).next().unwrap_or(name).trim())
}

/// A materialized view's file repeats its inner table's engine; the inner
/// table has its own file and its own data directory.
fn is_materialized_view(metadata: &str) -> bool {
    metadata.starts_with("ATTACH MATERIALIZED VIEW")
}

pub fn needs_table_conversion(metadata: &str) -> bool {
    !is_materialized_view(metadata)
        && engine(metadata).is_some_and(|e| e.ends_with("MergeTree") && !e.starts_with("Replicated"))
}

/// The first release whose server converts a flagged table itself.
const FIRST_RELEASE_WITH_THE_FLAG: (u32, u32) = (24, 2);

/// How a `MergeTree` table of a standalone volume becomes a replicated one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableConversion {
    /// The server does it while loading the table (`convert_to_replicated`).
    Flag,
    /// The wrapper rewrites the engine; `conversion.rs` registers the table.
    Rewrite,
}

impl TableConversion {
    /// A release that cannot be read is taken for a current one.
    pub fn for_release(release: Option<(u32, u32)>) -> Self {
        if release.is_none_or(|release| release >= FIRST_RELEASE_WITH_THE_FLAG) {
            Self::Flag
        } else {
            Self::Rewrite
        }
    }
}

/// The Keeper path and replica name the server gives a table it converts
/// (`default_replica_path`, `default_replica_name`), as `plain_engine` reads
/// them back.
const REPLICATED_ARGUMENTS: &str = "'/clickhouse/tables/{uuid}/{shard}', '{replica}'";

/// A table's metadata with its `MergeTree`-family engine made replicated: the
/// name gets the prefix and the Keeper path and replica name go in front of
/// the engine's own arguments. `Ok(None)` for a table that needs no
/// conversion; an error when its engine line does not read as expected.
pub fn replicated_table(metadata: &str) -> Result<Option<String>> {
    if !needs_table_conversion(metadata) {
        return Ok(None);
    }
    let Some(line) = metadata.lines().find(|l| l.starts_with("ENGINE = ")) else {
        return Ok(None);
    };
    let unexpected = || anyhow::anyhow!("unexpected engine definition: {line}");
    let definition = &line["ENGINE = ".len()..];
    let (name, arguments) = match definition.split_once('(') {
        Some((name, arguments)) => (name, Some(arguments)),
        None => (definition, None),
    };
    if !name.ends_with("MergeTree") || !name.chars().all(|c| c.is_ascii_alphabetic()) {
        return Err(unexpected());
    }
    let replicated = match arguments {
        None => format!("ENGINE = Replicated{name}({REPLICATED_ARGUMENTS})"),
        Some(rest) if rest.starts_with(')') => format!("ENGINE = Replicated{name}({REPLICATED_ARGUMENTS}{rest}"),
        Some(rest) => format!("ENGINE = Replicated{name}({REPLICATED_ARGUMENTS}, {rest}"),
    };
    Ok(Some(metadata.replacen(line, &replicated, 1)))
}

/// The end of the string literal that starts `text` (a `'`), past its closing
/// quote. ClickHouse writes quotes inside a literal with a backslash.
fn skip_literal(text: &str) -> Option<&str> {
    let mut chars = text.strip_prefix('\'')?.char_indices();
    while let Some((index, c)) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            '\'' => return Some(&text[index + 2..]),
            _ => {}
        }
    }
    None
}

/// A table's metadata with its `Replicated*MergeTree` engine made plain: the
/// name loses its prefix and the arguments lose the first two, the Keeper
/// path and the replica name. `Ok(None)` when the engine is not a replicated
/// one; an error when it is and its arguments do not read as expected.
pub fn plain_engine(metadata: &str) -> Result<Option<String>> {
    let Some(line) = metadata.lines().find(|l| l.starts_with("ENGINE = Replicated")) else {
        return Ok(None);
    };
    let unexpected = || anyhow::anyhow!("unexpected replicated engine definition: {line}");
    let (name, arguments) = line["ENGINE = Replicated".len()..]
        .split_once('(')
        .ok_or_else(unexpected)?;
    if !name.ends_with("MergeTree") || !name.chars().all(|c| c.is_ascii_alphabetic()) {
        return Err(unexpected());
    }
    let after_path = skip_literal(arguments).ok_or_else(unexpected)?;
    let after_replica = skip_literal(after_path.strip_prefix(", ").ok_or_else(unexpected)?)
        .ok_or_else(unexpected)?;
    let rest = after_replica.strip_prefix(", ").unwrap_or(after_replica);
    if !after_replica.starts_with(", ") && !after_replica.starts_with(')') {
        return Err(unexpected());
    }
    Ok(Some(metadata.replacen(line, &format!("ENGINE = {name}({rest}"), 1)))
}

/// Replace a metadata file through a temporary one beside it.
pub(crate) fn replace_file(path: &Path, content: &str) -> Result<()> {
    let tmp = path.with_extension("sql.railway-tmp");
    std::fs::write(&tmp, content).with_context(|| format!("failed to write {}", tmp.display()))?;
    crate::tls::hand_to_server_user(&tmp, &[])?;
    std::fs::rename(&tmp, path).with_context(|| format!("failed to replace {}", path.display()))
}

/// The user databases under `metadata_dir`: name, path of the `.sql` file and
/// its content.
fn user_databases(metadata_dir: &Path) -> Vec<(String, std::path::PathBuf, String)> {
    let Ok(entries) = std::fs::read_dir(metadata_dir) else {
        // A fresh volume: no database yet.
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?.strip_suffix(".sql")?.to_string();
            if SYSTEM_DATABASES.contains(&name.as_str()) {
                return None;
            }
            let sql = std::fs::read_to_string(&path).ok()?;
            Some((name, path, sql))
        })
        .collect()
}

/// Make the user databases under `data_dir` loadable without Keeper: every
/// `Replicated*MergeTree` table gets its plain engine back, a conversion that
/// was asked for and never finished is called off, and every `Replicated`
/// database is declared `Atomic` again. Returns the databases changed.
/// Nothing is written for a database when one of its tables does not read
/// as expected.
pub fn revert_offline(data_dir: &Path) -> Result<Vec<String>> {
    let metadata_dir = data_dir.join("metadata");
    let mut reverted = Vec::new();
    for (name, path, database_sql) in user_databases(&metadata_dir) {
        let replicated_line = database_sql.lines().find(|l| l.starts_with("ENGINE = Replicated("));

        let mut rewrites = Vec::new();
        let mut flags = Vec::new();
        if let Ok(entries) = std::fs::read_dir(metadata_dir.join(&name)) {
            for entry in entries.flatten() {
                let table_path = entry.path();
                if table_path.extension().and_then(|e| e.to_str()) != Some("sql") {
                    continue;
                }
                let Ok(table_sql) = std::fs::read_to_string(&table_path) else {
                    continue;
                };
                // A flag still there is a conversion asked for and not
                // begun, or one the server could not start for lack of
                // Keeper: called off. One stopped after the flag was dropped
                // is finished by conversion.rs.
                if let Some(uuid) = table_uuid(&table_sql) {
                    let flag = data_dir.join("store").join(&uuid[..3]).join(uuid).join(CONVERT_FLAG);
                    if flag.exists() {
                        flags.push(flag);
                    }
                }
                if let Some(plain) = plain_engine(&table_sql)
                    .with_context(|| format!("cannot make {} standalone", table_path.display()))?
                {
                    rewrites.push((table_path, plain));
                }
            }
        }
        if replicated_line.is_none() && rewrites.is_empty() && flags.is_empty() {
            continue;
        }

        // Tables first: stopped halfway, the next start finishes the job.
        for (table_path, plain) in &rewrites {
            replace_file(table_path, plain)?;
        }
        for flag in &flags {
            std::fs::remove_file(flag).with_context(|| format!("failed to remove {}", flag.display()))?;
        }
        if let Some(line) = replicated_line {
            replace_file(&path, &database_sql.replacen(line, "ENGINE = Atomic", 1))?;
        }
        info!(
            database = name,
            tables = rewrites.len(),
            conversions_called_off = flags.len(),
            "database made standalone"
        );
        reverted.push(name);
    }
    revert_dropped_tables(data_dir);
    Ok(reverted)
}

/// Give the tables that wait in `metadata_dropped` their plain engine back.
/// A dropped table stays there until the server removes its data, eight
/// minutes after the `DROP` by default. One still declared
/// `Replicated*MergeTree` cannot be loaded by a server without Keeper, which
/// logs an error for it at its first start; with its plain engine the server
/// loads it and finishes the drop as for any table. A file that does not
/// read as expected is left to the server, as before.
fn revert_dropped_tables(data_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(data_dir.join("metadata_dropped")) else {
        return;
    };
    let mut rewritten = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        let Ok(sql) = std::fs::read_to_string(&path) else {
            continue;
        };
        match plain_engine(&sql).and_then(|plain| plain.map(|plain| replace_file(&path, &plain)).transpose()) {
            Ok(Some(())) => rewritten += 1,
            Ok(None) => {}
            Err(error) => warn!(table = %path.display(), error = format!("{error:#}"), "dropped table left as it is"),
        }
    }
    if rewritten > 0 {
        info!(tables = rewritten, "dropped tables made standalone");
    }
}

/// Declare every user `Atomic` database under `data_dir` replicated and
/// convert its `MergeTree` tables the way this server allows. Returns the
/// databases changed.
pub fn convert_offline(data_dir: &Path, tables: TableConversion) -> Result<Vec<String>> {
    let metadata_dir = data_dir.join("metadata");
    let mut converted = Vec::new();
    for (name, path, database_sql) in user_databases(&metadata_dir) {
        if engine(&database_sql) != Some("Atomic") {
            continue;
        }
        if !is_plain_name(&name) {
            warn!(database = name, "database name is not plain; left unreplicated");
            continue;
        }

        let flagged = convert_tables(data_dir, &metadata_dir.join(&name), tables)?;
        let rewritten = database_sql.replacen(
            "ENGINE = Atomic",
            &format!("ENGINE = {}", replicated_engine(&name)),
            1,
        );
        replace_file(&path, &rewritten)?;
        info!(database = name, tables = flagged, "database declared replicated");
        converted.push(name);
    }
    Ok(converted)
}

/// Flag the `MergeTree` tables of one database, or rewrite their engine;
/// returns how many. Tables before their database: stopped halfway, the next
/// start finds the database still `Atomic` and takes the rest.
fn convert_tables(data_dir: &Path, tables_dir: &Path, how: TableConversion) -> Result<usize> {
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
        // Recorded first: the server does not resume a conversion it was
        // stopped in the middle of (conversion.rs).
        match how {
            TableConversion::Flag => {
                conversion::note(data_dir, uuid)?;
                let flag = table_dir.join(CONVERT_FLAG);
                std::fs::write(&flag, b"")
                    .with_context(|| format!("failed to write {}", flag.display()))?;
                crate::tls::hand_to_server_user(&flag, &[])?;
            }
            TableConversion::Rewrite => {
                let replicated = match replicated_table(&table_sql) {
                    Ok(Some(replicated)) => replicated,
                    Ok(None) => continue,
                    Err(e) => {
                        warn!(table = %path.display(), error = %format!("{e:#}"), "left unreplicated");
                        continue;
                    }
                };
                conversion::note(data_dir, uuid)?;
                replace_file(&path, &replicated)?;
            }
        }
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
    /// Make the database of this node, which no other has, a replicated one
    /// where it stands (in_place.rs).
    ConvertInPlace(String),
}

/// What one pass does, from what this node has and what Keeper knows.
///
/// `made_here` is `None` on a server that cannot convert a database while it
/// runs, else the databases this node is converting (in_place.rs).
pub fn plan(
    local: &[LocalDatabase],
    in_keeper: &BTreeSet<String>,
    wanted: Option<&str>,
    join_only: bool,
    made_here: Option<&BTreeSet<String>>,
) -> Vec<Action> {
    let mut actions = Vec::new();
    let find = |name: &str| local.iter().find(|d| d.name == name);
    // The two databases every node is born with: on a replica that only
    // joins they are the first replica's to bring, and on the first one they
    // are empty when it has anything to do about them here.
    let born_with = |name: &str| name == "default" || Some(name) == wanted;
    let converts_in_place = |name: &str| made_here.is_some() && !born_with(name);

    for database in local {
        // A replica that only joins registers what it converted itself.
        let registers = !join_only || made_here.is_some_and(|made| made.contains(&database.name));
        if registers && database.engine == "Replicated" && !in_keeper.contains(&database.name) {
            actions.push(Action::Register(database.name.clone()));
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
                // Converted where it stands instead, when the server can:
                // nothing is dropped, so a table created this instant is
                // not dropped with it.
                .filter(|d| !(d.engine == "Atomic" && converts_in_place(&d.name)))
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

    // A database made on this node after the cluster existed, on any replica.
    for database in local {
        if database.engine == "Atomic"
            && converts_in_place(&database.name)
            && is_plain_name(&database.name)
            && !in_keeper.contains(&database.name)
        {
            actions.push(Action::ConvertInPlace(database.name.clone()));
        }
    }
    actions
}

/// The record, on the volume, of the replicated databases this replica has
/// had: a line each, the name and the id Keeper gave the database's node when
/// it was made there (`czxid`).
const HELD_FILE: &str = "railway-databases-held";

fn read_held(path: &Path) -> Result<BTreeMap<String, String>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(text
            .lines()
            .filter_map(|line| line.split_once('\t'))
            .map(|(name, id)| (name.to_string(), id.to_string()))
            .collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(e).with_context(|| format!("failed to read {}", path.display())),
    }
}

/// The databases Keeper knows that were dropped on this replica; `held` is
/// brought up to date with what the replica has now.
///
/// A database Keeper knows and this replica lacks is created here (`plan`):
/// that is how a replica joins. It is also what a database looks like after
/// `DROP DATABASE` ran here while another replica still has it, because that
/// one is stopped or runs the same statement a moment later. Created again,
/// the database would be back on every replica within a pass, with its
/// tables. So a replica records the databases it has, and does not create
/// again one it had: the same name under the same id in Keeper. A database
/// dropped everywhere and made again has a new id, and is created.
///
/// `in_keeper` gives each database's id. The configured database (`wanted`)
/// is never left out: a replica is not ready without it.
pub fn dropped_here(
    local: &[LocalDatabase],
    in_keeper: &BTreeMap<String, String>,
    held: &mut BTreeMap<String, String>,
    wanted: Option<&str>,
) -> BTreeSet<String> {
    let mut dropped = BTreeSet::new();
    for (name, id) in in_keeper {
        match local.iter().find(|d| &d.name == name) {
            Some(database) if database.engine == "Replicated" => {
                held.insert(name.clone(), id.clone());
            }
            Some(_) => {}
            None if held.get(name) == Some(id) && wanted != Some(name.as_str()) => {
                dropped.insert(name.clone());
            }
            None => {}
        }
    }
    held.retain(|name, _| in_keeper.contains_key(name));
    dropped
}

/// A database Keeper lists and this replica lacks: its id in Keeper, and the
/// replicas that hold it and are up.
pub type Lacking = BTreeMap<String, (String, BTreeSet<String>)>;

/// For each database of the last `Lacking`: its id, and since when each
/// replica has been found holding it, up, at every pass.
pub type Held = BTreeMap<String, (String, BTreeMap<String, Instant>)>;

/// How long a replica must have held a database, up, before a replica that
/// never had it creates it. Longer than a Keeper session lives without its
/// server (30 s, the server's default): a replica that died still counts as
/// up for that long, and so does one that was stopped when its server did
/// not close the session on its way out (seen on 25.8).
pub const HELD_FOR: Duration = Duration::from_secs(40);

/// The databases of `lacking` that are not created on this pass, which runs
/// at `now`. `held` is what the passes before found, and is brought up to
/// date.
///
/// A replica that has just dropped a database sees, for a moment, what a
/// replica that never had it sees: Keeper lists it, for the replicas that run
/// the same `DROP` a moment later, or for one that is stopped and drops it
/// when it is back. The record (`dropped_here`) tells the two apart only when
/// the database lived long enough to get into it, which is a pass. So a
/// database this replica has no record of is created here once some replica
/// has held it, up, for `HELD_FOR` without a break: a `DROP` on its way
/// through the cluster is over long before, and a database that only a
/// stopped replica holds has nothing to copy from until that one is back,
/// when it runs the `DROP` it missed. Time, not passes: they come two seconds
/// apart while this replica is behind, as it is right after a `DROP`.
pub fn not_yet(lacking: &Lacking, held: &mut Held, now: Instant) -> BTreeSet<String> {
    let mut waiting = BTreeSet::new();
    let mut found = Held::new();
    for (name, (id, up)) in lacking {
        let before = held.get(name).filter(|(was, _)| was == id).map(|(_, since)| since);
        let since: BTreeMap<String, Instant> = up
            .iter()
            .map(|replica| {
                let first = before.and_then(|since| since.get(replica)).copied().unwrap_or(now);
                (replica.clone(), first)
            })
            .collect();
        if !since.values().any(|first| now.duration_since(*first) >= HELD_FOR) {
            waiting.insert(name.clone());
        }
        found.insert(name.clone(), (id.clone(), since));
    }
    *held = found;
    waiting
}

/// Whether this node has as many tables in every database Keeper knows as
/// Keeper lists for it. A replica that starts empty gets a database first and
/// its tables a moment later: in between, a query for any of them fails with
/// "unknown table", and no table is behind because none is there yet.
pub fn has_every_table(local: &[LocalDatabase], in_keeper: &[(String, u64)]) -> bool {
    in_keeper.iter().all(|(database, tables)| {
        local
            .iter()
            .any(|d| &d.name == database && d.engine == "Replicated" && d.tables >= *tables)
    })
}

/// Shared with the health server.
#[derive(Default)]
pub struct ReplicationState {
    /// The configured database is here and replicated.
    pub joined: AtomicBool,
    /// Every table Keeper lists was here at least once since this start.
    /// Not looked at again after that: a table created on another replica
    /// later must not take this one out of the edge for the seconds it takes
    /// to arrive.
    pub has_tables: AtomicBool,
    /// No table is further behind than the configured delay.
    pub caught_up: AtomicBool,
    /// The server is about to be stopped and started again, or is being: what
    /// it answers until then is not what it will hold.
    pub restarting: AtomicBool,
}

impl ReplicationState {
    pub fn ready(&self) -> std::result::Result<(), &'static str> {
        if self.restarting.load(Ordering::Relaxed) {
            return Err("registering the databases");
        }
        if !self.joined.load(Ordering::Relaxed) {
            return Err("joining the cluster");
        }
        if !self.has_tables.load(Ordering::Relaxed) {
            return Err("receiving the tables");
        }
        if !self.caught_up.load(Ordering::Relaxed) {
            return Err("replica is behind");
        }
        Ok(())
    }
}

/// What the first replica still lacks of what the other replicas hold: a
/// table that has parts to fetch or log entries not read yet, a database with
/// DDL not applied yet, or either one cut off from Keeper (it cannot know what
/// it lacks). The first replica is the one a revert to standalone keeps, so
/// this is the data such a revert would lose.
const TABLES_BEHIND: &str = "SELECT count() FROM system.replicas \
     WHERE is_readonly OR is_session_expired OR inserts_in_queue > 0 OR log_pointer < log_max_index \
     FORMAT TSV";
const DATABASES_BEHIND: &str = "SELECT count() FROM system.database_replicas \
     WHERE is_readonly OR is_session_expired OR log_ptr < max_log_ptr FORMAT TSV";
const HAS_DATABASE_REPLICAS: &str = "SELECT count() FROM system.tables \
     WHERE database = 'system' AND name = 'database_replicas' FORMAT TSV";

/// Whether this server has `system.database_replicas` (it came with 25.9).
/// Asked once: the server's version does not change under a running wrapper.
static DATABASE_REPLICAS_TABLE: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();

async fn count(client: &Client, sql: &str) -> Result<u64> {
    let body = client.query(sql).await?;
    body.trim()
        .parse()
        .with_context(|| format!("unexpected answer to a lag query: {}", body.trim()))
}

/// Whether what Keeper holds says this replica has applied every entry of the
/// database's log. Anything else, a missing node included, is "behind".
fn log_is_applied(answer: &str) -> bool {
    let mut pointers = answer.split_whitespace().map(str::parse::<i64>);
    matches!((pointers.next(), pointers.next()), (Some(Ok(max)), Some(Ok(own))) if own >= max)
}

/// The same count as [`DATABASES_BEHIND`], read from Keeper, for the servers
/// without that table. A database Keeper cannot be asked about counts.
async fn databases_behind_from_keeper(client: &Client) -> Result<u64> {
    let names = client
        .query("SELECT name FROM system.databases WHERE engine = 'Replicated' FORMAT TSV")
        .await?;
    let mut behind = 0;
    for database in names.lines().filter(|name| is_plain_name(name)) {
        let path = format!("{KEEPER_DATABASES}/{database}");
        let answer = client
            .query(&format!(
                "SELECT \
                 (SELECT toInt64OrNull(value) FROM system.zookeeper WHERE path = '{path}' AND name = 'max_log_ptr'), \
                 (SELECT toInt64OrNull(value) FROM system.zookeeper \
                  WHERE path = concat('{path}/replicas/', getMacro('shard'), '|', getMacro('replica')) AND name = 'log_ptr') \
                 FORMAT TSV"
            ))
            .await;
        if !answer.is_ok_and(|body| log_is_applied(&body)) {
            behind += 1;
        }
    }
    Ok(behind)
}

/// `None` when the first replica holds everything, else why it does not.
pub async fn first_replica_lag(client: &Client) -> Result<Option<String>> {
    let tables = count(client, TABLES_BEHIND).await?;
    let has_table = DATABASE_REPLICAS_TABLE
        .get_or_try_init(|| async { count(client, HAS_DATABASE_REPLICAS).await.map(|n| n > 0) })
        .await?;
    let databases = if *has_table {
        count(client, DATABASES_BEHIND).await?
    } else {
        databases_behind_from_keeper(client).await?
    };
    Ok(lag_reason(tables, databases))
}

fn lag_reason(tables: u64, databases: u64) -> Option<String> {
    match (tables, databases) {
        (0, 0) => None,
        (t, 0) => Some(format!("{t} table(s) behind the other replicas")),
        (0, d) => Some(format!("{d} database(s) behind the other replicas")),
        (t, d) => Some(format!("{t} table(s) and {d} database(s) behind the other replicas")),
    }
}

/// What the reconciler needs on a server that does not register a database
/// itself (before 25.8, registration.rs).
pub struct ByHand {
    pub data_dir: PathBuf,
    /// True while a table conversion is unfinished (conversion.rs).
    pub converting: Arc<AtomicBool>,
    /// Asks for the server to be stopped and started again.
    pub restart: Arc<Notify>,
    /// True on a server with no `MOVE` for users and roles (before 23.8):
    /// the start that registers the databases moves them too (access.rs).
    pub moves_access: bool,
}

/// What the reconciler needs on a server that registers a database itself:
/// there it also converts, while the server runs, a database made after the
/// cluster existed (in_place.rs).
pub struct InPlace {
    pub data_dir: PathBuf,
    /// True while a table conversion of this start is unfinished
    /// (conversion.rs): its record is not shared.
    pub converting: Arc<AtomicBool>,
}

/// One table definition as Keeper lists it for a database.
#[derive(serde::Deserialize)]
struct Listed {
    name: String,
    value: String,
}

pub struct Reconciler {
    config: ReplicationConfig,
    client: Client,
    state: Arc<ReplicationState>,
    by_hand: Option<ByHand>,
    in_place: Option<InPlace>,
    /// What each database that awaits a conversion in place looked like at
    /// the last pass: it is converted once a pass finds it unchanged.
    last_seen: Mutex<BTreeMap<String, String>>,
    /// The last thing said about each such database, to say it once.
    said: Mutex<BTreeMap<String, String>>,
    /// When a conversion in place last failed, for each database: it takes
    /// the database away for a moment, so it is not tried at every pass.
    failed: Mutex<BTreeMap<String, std::time::Instant>>,
    data_dir: PathBuf,
    /// The dropped databases the log has already named.
    named_as_dropped: Mutex<BTreeSet<String>>,
    /// The databases this replica lacked at the last pass, and who has held
    /// them since when (`not_yet`).
    lacking: Mutex<Held>,
    /// The ones only replicas that are down hold, which the log has named.
    named_as_unheld: Mutex<BTreeSet<String>>,
}

/// How long a database whose conversion in place failed is left alone.
const RETRY_IN_PLACE_AFTER: Duration = Duration::from_secs(600);

impl Reconciler {
    /// `by_hand` is `None` when the server registers a database itself, and
    /// `in_place` when it does not.
    pub fn new(
        config: ReplicationConfig,
        http_port: u16,
        state: Arc<ReplicationState>,
        by_hand: Option<ByHand>,
        in_place: Option<InPlace>,
        data_dir: PathBuf,
    ) -> Self {
        Self {
            client: Client::new(http_port, &config.user, &config.password),
            config,
            state,
            by_hand,
            in_place,
            last_seen: Mutex::default(),
            said: Mutex::default(),
            failed: Mutex::default(),
            data_dir,
            named_as_dropped: Mutex::new(BTreeSet::new()),
            lacking: Mutex::new(Held::new()),
            named_as_unheld: Mutex::new(BTreeSet::new()),
        }
    }

    async fn query(&self, sql: &str) -> Result<String> {
        self.client.query(sql).await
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

    /// The replicated databases Keeper knows: the ones with a replica
    /// registered. Walks down from the root: listing a path that does not
    /// exist yet is an error, and "nothing registered yet" must not look like
    /// "Keeper did not answer".
    ///
    /// A database path without replicas does not count. Before 26, a server
    /// that starts with a `Replicated` database Keeper has never seen creates
    /// that path itself, empty, and leaves its own replica out: taking it for
    /// registered would skip the restore here and let a joining replica
    /// attach to a database with no tables.
    async fn databases_in_keeper(&self) -> Result<BTreeSet<String>> {
        let mut path = String::new();
        for segment in KEEPER_DATABASES.trim_start_matches('/').split('/') {
            let parent = if path.is_empty() { "/" } else { path.as_str() };
            if !self.keeper_children(parent).await?.contains(segment) {
                return Ok(BTreeSet::new());
            }
            path = format!("{path}/{segment}");
        }
        let mut registered = BTreeSet::new();
        for database in self.keeper_children(&path).await? {
            if !is_plain_name(&database) {
                registered.insert(database);
                continue;
            }
            let replicas = self
                .query(&format!(
                    "SELECT numChildren FROM system.zookeeper \
                     WHERE path = '{path}/{database}' AND name = 'replicas' FORMAT TSV"
                ))
                .await?;
            if replicas.trim().parse::<u64>().unwrap_or(0) > 0 {
                registered.insert(database);
            }
        }
        Ok(registered)
    }

    /// The replicas registered in Keeper for `database` that are up: each
    /// holds an ephemeral node, `active`, for as long as its session lives.
    async fn holders_up(&self, database: &str) -> Result<BTreeSet<String>> {
        let replicas = format!("{KEEPER_DATABASES}/{database}/replicas");
        let mut up = BTreeSet::new();
        for replica in self.keeper_children(&replicas).await? {
            let path = format!("{replicas}/{}", replica.replace('\\', "\\\\").replace('\'', "\\'"));
            if self.keeper_children(&path).await?.contains("active") {
                up.insert(replica);
            }
        }
        Ok(up)
    }

    /// The databases of `in_keeper` that this pass does not create here: the
    /// ones dropped on this replica (`dropped_here`) and the ones it never
    /// had that it does not join yet (`not_yet`). Keeps the record on the
    /// volume.
    async fn left_out(&self, local: &[LocalDatabase], in_keeper: &BTreeSet<String>) -> Result<BTreeSet<String>> {
        let mut ids = BTreeMap::new();
        if !in_keeper.is_empty() {
            let body = self
                .query(&format!(
                    "SELECT name, czxid FROM system.zookeeper WHERE path = '{KEEPER_DATABASES}' FORMAT TSV"
                ))
                .await?;
            ids = body
                .lines()
                .filter_map(|line| line.split_once('\t'))
                .filter(|(name, _)| in_keeper.contains(*name) && is_plain_name(name))
                .map(|(name, id)| (name.to_string(), id.to_string()))
                .collect();
        }
        let path = self.data_dir.join(HELD_FILE);
        // No record yet: a replica that is joining, which creates every
        // database Keeper lists at once.
        let joining = !path.exists();
        let before = read_held(&path)?;
        let mut held = before.clone();
        let dropped = dropped_here(local, &ids, &mut held, self.config.database.as_deref());
        if held != before {
            let lines: String = held.iter().map(|(name, id)| format!("{name}\t{id}\n")).collect();
            replace_file(&path, &lines)?;
        }
        {
            let mut named = self.named_as_dropped.lock().unwrap();
            for database in dropped.difference(&named.clone()) {
                info!(
                    database,
                    "dropped on this replica while Keeper still lists it for another: not created here again"
                );
            }
            *named = dropped.clone();
        }

        let mut lacking = Lacking::new();
        if !joining {
            for (name, id) in &ids {
                let here = local.iter().any(|d| &d.name == name);
                if here || dropped.contains(name) || self.config.database.as_deref() == Some(name.as_str()) {
                    continue;
                }
                // Gone from Keeper between two questions: nobody holds it.
                let up = self.holders_up(name).await.unwrap_or_default();
                lacking.insert(name.clone(), (id.clone(), up));
            }
        }
        let waiting = not_yet(&lacking, &mut self.lacking.lock().unwrap(), Instant::now());
        let unheld: BTreeSet<String> = waiting.iter().filter(|name| lacking[*name].1.is_empty()).cloned().collect();
        let mut named = self.named_as_unheld.lock().unwrap();
        for database in unheld.difference(&named.clone()) {
            info!(
                database,
                "Keeper lists it only for replicas that are down: not created here until one is up"
            );
        }
        *named = unheld;
        Ok(dropped.union(&waiting).cloned().collect())
    }

    /// How many tables Keeper lists for each replicated database it knows.
    async fn tables_in_keeper(&self, databases: &BTreeSet<String>) -> Result<Vec<(String, u64)>> {
        let mut listed = Vec::new();
        for database in databases.iter().filter(|d| is_plain_name(d)) {
            let tables = self
                .keeper_children(&format!("{KEEPER_DATABASES}/{database}/metadata"))
                .await?;
            listed.push((database.clone(), tables.len() as u64));
        }
        Ok(listed)
    }

    /// Drop what Keeper holds under this replica's name for a database this
    /// node is about to create.
    ///
    /// The name is the service id. A registration that is there while the
    /// database is not here was made by this same service on a volume it no
    /// longer has (wiped, or replaced by an empty one). The server refuses
    /// to join over it (`REPLICA_ALREADY_EXISTS`: the database it creates has
    /// another UUID) and nothing else removes it, so the replica would never
    /// be healthy again.
    ///
    /// The tables go first. Every replicated table of the database has a
    /// replica of this server under its own path, and the tables the
    /// database brings back would be refused the same way. Only the tables
    /// Keeper lists for this database are looked at: nothing here is creating
    /// them, since the database does not exist yet.
    ///
    /// A replica that is running is left alone, here and by the server, so a
    /// second service started with the same id takes nothing from the first:
    /// the pass fails and is tried again.
    async fn forget_lost_volume(&self, database: &str) -> Result<()> {
        let path = format!("{KEEPER_DATABASES}/{database}");
        let own = database_replica(&self.config.replica);
        let replicas = format!("{path}/replicas");
        if !registration::children(&self.client, &replicas).await?.contains(&own) {
            return Ok(());
        }
        // The container that held the volume may have died seconds ago: its
        // Keeper session, and with it the server's refusal, lasts a little
        // longer. Asked here, so that waiting leaves no error in the log.
        if registration::children(&self.client, &format!("{replicas}/{own}"))
            .await?
            .contains("active")
        {
            bail!("the replica that held {database} before has not left Keeper yet");
        }
        warn!(
            database,
            "Keeper lists this replica for a database its volume does not have: \
             the volume was replaced. Dropping what the old one registered"
        );
        let macros: Vec<(String, String)> = self
            .query("SELECT macro, substitution FROM system.macros FORMAT TSVRaw")
            .await?
            .lines()
            .filter_map(|line| line.split_once('\t'))
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        let definitions = self
            .query(&format!(
                "SELECT name, value FROM system.zookeeper WHERE path = '{path}/metadata' FORMAT JSONEachRow"
            ))
            .await?;
        for line in definitions.lines() {
            let listed: Listed = serde_json::from_str(line).context("unexpected answer for the tables Keeper lists")?;
            let Some((list, name)) = table_registration(database, &listed.name, &listed.value, &macros) else {
                continue;
            };
            // `IN`, not `=`: a path that is missing is left out instead of
            // being an error, and a table dropped since has none.
            let registered = self
                .query(&format!(
                    "SELECT count() FROM system.zookeeper WHERE path IN ({}) AND name = {} FORMAT TSVRaw",
                    conversion::literal(&list),
                    conversion::literal(&name)
                ))
                .await?;
            if registered.trim() == "0" {
                continue;
            }
            let table = list.trim_end_matches("/replicas");
            self.query(&format!(
                "SYSTEM DROP REPLICA {} FROM ZKPATH {}",
                conversion::literal(&name),
                conversion::literal(table)
            ))
            .await
            .with_context(|| format!("cannot drop the old replica of {table}"))?;
        }
        self.query(&format!(
            "SYSTEM DROP DATABASE REPLICA {} FROM ZKPATH '{path}'",
            conversion::literal(&own)
        ))
        .await
        .with_context(|| format!("cannot drop the old replica of {database}"))?;
        Ok(())
    }

    async fn apply(&self, action: &Action) -> Result<()> {
        match action {
            Action::Register(database) => {
                info!(database, "registering the database in Keeper");
                self.query(&format!("SYSTEM RESTORE DATABASE REPLICA `{database}`"))
                    .await?;
            }
            Action::Create { database, drop_first } => {
                if self.by_hand.is_some() {
                    // The server registers this replica under its own name:
                    // one that changes at the next deploy would lock it out.
                    let name = self.query("SELECT fqdn() FORMAT TSVRaw").await?;
                    if name.trim_end() != self.config.interserver_host {
                        bail!(
                            "the server takes {} for its own name, not {}: {database} is not created",
                            name.trim_end(),
                            self.config.interserver_host
                        );
                    }
                }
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
            Action::ConvertInPlace(database) => self.convert_in_place(database).await?,
        }
        Ok(())
    }

    /// Say something about a database once, not at every pass. `about` keeps
    /// two subjects of one database apart.
    fn say_once(&self, about: &str, database: &str, message: String) {
        let key = format!("{about}/{database}");
        let mut said = self.said.lock().unwrap_or_else(|e| e.into_inner());
        if said.get(&key) != Some(&message) {
            warn!(database, "{message}");
            said.insert(key, message);
        }
    }

    /// Name, once, the tables of the replicated databases that cannot
    /// replicate. `Log`, `Join` and the like have no replicated form: each
    /// replica has the table and keeps its own rows, and nothing else says
    /// so. Views and dictionaries keep no rows and are not named.
    async fn name_tables_that_stay_local(&self) -> Result<()> {
        let rows = self
            .query(
                "SELECT database, arrayStringConcat(arraySort(groupArray(name)), ', ') FROM system.tables \
                 WHERE database IN (SELECT name FROM system.databases WHERE engine = 'Replicated') \
                 AND engine NOT LIKE 'Replicated%' AND engine != 'MaterializedView' AND notEmpty(data_paths) \
                 GROUP BY database ORDER BY database FORMAT TSVRaw",
            )
            .await?;
        for row in rows.lines() {
            let Some((database, tables)) = row.split_once('\t') else {
                continue;
            };
            self.say_once(
                "local",
                database,
                format!(
                    "these tables have no replicated engine ({tables}): each replica keeps its own rows, \
                     a write on one does not reach the others"
                ),
            );
        }
        Ok(())
    }

    /// Whether nothing was created, written or merged in the database since
    /// the pass before, and it is small enough to convert while clients use
    /// the server. A script that creates a database goes on to create its
    /// tables and fill them: the conversion waits for it to be done.
    async fn is_quiet(&self, database: &str) -> Result<bool> {
        let seen = self
            .query(&format!(
                "SELECT \
                 (SELECT count() FROM system.tables WHERE database = '{database}'), \
                 (SELECT toUnixTimestamp(max(metadata_modification_time)) FROM system.tables WHERE database = '{database}'), \
                 (SELECT count() FROM system.parts WHERE database = '{database}'), \
                 (SELECT toUnixTimestamp(max(modification_time)) FROM system.parts WHERE database = '{database}'), \
                 (SELECT count() FROM system.merges WHERE database = '{database}'), \
                 (SELECT count() FROM system.mutations WHERE database = '{database}' AND NOT is_done) \
                 FORMAT TSVRaw"
            ))
            .await?
            .trim_end()
            .to_string();
        let unchanged = {
            let mut last_seen = self.last_seen.lock().unwrap_or_else(|e| e.into_inner());
            last_seen.insert(database.to_string(), seen.clone()).as_deref() == Some(seen.as_str())
        };
        let fields: Vec<u64> = seen.split('\t').map(|f| f.parse().unwrap_or(u64::MAX)).collect();
        let &[_, _, parts, _, merges, mutations] = fields.as_slice() else {
            bail!("unexpected answer about {database}: {seen}");
        };
        if parts > in_place::MOST_PARTS {
            self.say_once(
                "convert",
                database,
                format!(
                    "this database was made after the cluster and is on this replica only; with more than {} parts \
                     it is not converted while the server runs{}",
                    in_place::MOST_PARTS,
                    if self.config.join_only { "" } else { ": the next start converts it" }
                ),
            );
            return Ok(false);
        }
        Ok(unchanged && merges == 0 && mutations == 0)
    }

    /// Detach the database, rewrite its files as a replicated one, attach it
    /// again. What is left (Keeper, the tables) is `finish_made_here`'s, at
    /// this pass and at every one after until it is done.
    async fn convert_in_place(&self, database: &str) -> Result<()> {
        let Some(in_place) = &self.in_place else {
            return Ok(());
        };
        // One at a time, and never beside the conversions of this start:
        // both keep their tables in the same record.
        if in_place.converting.load(Ordering::Relaxed) || !in_place::pending(&in_place.data_dir).is_empty() {
            return Ok(());
        }
        let failed_lately = self
            .failed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(database)
            .is_some_and(|at| at.elapsed() < RETRY_IN_PLACE_AFTER);
        if failed_lately || !self.is_quiet(database).await? {
            return Ok(());
        }
        info!(database, "this database was made after the cluster and is on this replica only: converting it in place");
        in_place::mark(&in_place.data_dir, database)?;
        if let Err(e) = self.query(&format!("DETACH DATABASE `{database}`")).await {
            in_place::clear(&in_place.data_dir, database)?;
            return Err(e.context(format!("cannot detach {database}")));
        }
        let mut undo = Vec::new();
        let attached = match in_place::rewrite(&in_place.data_dir, database, &mut undo) {
            Ok(tables) => self
                .query(&format!("ATTACH DATABASE `{database}`"))
                .await
                .map(|_| tables),
            Err(e) => Err(e),
        };
        match attached {
            Ok(tables) => {
                info!(database, tables, "the database is attached again, replicated");
                Ok(())
            }
            Err(e) => {
                self.failed
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(database.to_string(), std::time::Instant::now());
                let back = in_place::roll_back(&undo)
                    .and(self.query(&format!("ATTACH DATABASE `{database}`")).await.map(|_| ()));
                match back {
                    Ok(()) => {
                        in_place::clear(&in_place.data_dir, database)?;
                        Err(e.context(format!("{database} was not converted, and is attached again as it was")))
                    }
                    // The name stays on record: every pass tries to attach it.
                    Err(back) => Err(e.context(format!(
                        "{database} was not converted and is still detached ({back:#})"
                    ))),
                }
            }
        }
    }

    /// The rest of a conversion in place, from whatever state the database
    /// is in: a stop anywhere above leaves one of these.
    async fn finish_made_here(&self, in_place: &InPlace, database: &str) -> Result<()> {
        let engine = self
            .query(&format!("SELECT engine FROM system.databases WHERE name = '{database}' FORMAT TSVRaw"))
            .await?;
        match engine.trim() {
            // Detached, and not attached again.
            "" if in_place::is_declared(&in_place.data_dir, database) => {
                self.query(&format!("ATTACH DATABASE `{database}`")).await?;
                return Ok(());
            }
            "Replicated" => {}
            // Dropped meanwhile, or put back as it was.
            _ => return in_place::clear(&in_place.data_dir, database),
        }

        let own = format!("1|{}", self.config.replica);
        let registered = self
            .query(&format!(
                "SELECT count() FROM system.zookeeper WHERE path IN ('{KEEPER_DATABASES}/{database}/replicas') \
                 AND name = {} FORMAT TSVRaw",
                conversion::literal(&own)
            ))
            .await?;
        if registered.trim() == "0" {
            info!(database, "registering the database in Keeper");
            self.query(&format!("SYSTEM RESTORE DATABASE REPLICA `{database}`")).await?;
        }

        if in_place.converting.load(Ordering::Relaxed) {
            // After a restart in the middle: this start finishes the tables.
            return Ok(());
        }
        let tables: Vec<conversion::Unfinished> = conversion::read(&in_place.data_dir)
            .into_iter()
            .map(|pending| conversion::Unfinished { pending, server_converts: false })
            .collect();
        if !tables.is_empty() {
            let finisher =
                conversion::Finisher::new(self.client.clone(), &in_place.data_dir, tables, Arc::new(AtomicBool::new(true)));
            if tokio::time::timeout(Duration::from_secs(120), finisher.run()).await.is_err() {
                bail!("the tables of {database} are not all registered in Keeper yet");
            }
        }
        in_place::clear(&in_place.data_dir, database)?;
        info!(database, "the database is replicated: the other replicas create it and fetch its rows");

        Ok(())
    }

    /// Register `databases` on a server that has no statement for it, then
    /// ask for the restart at which the server takes them as registered.
    async fn register_by_hand(&self, by_hand: &ByHand, databases: &[&str]) -> Result<()> {
        // A restart in the middle of a table conversion would leave the
        // table for conversion.rs to finish; the definitions are not final
        // before that either.
        if by_hand.converting.load(Ordering::Relaxed) {
            bail!("tables are still converting");
        }
        if registration::is_pending(&by_hand.data_dir) {
            if by_hand.moves_access {
                // Before the databases: a failure here is tried again at the
                // next pass, while this start can still write to Keeper.
                crate::access::move_by_hand(&self.client, &by_hand.data_dir)
                    .await
                    .context("cannot move the users and roles of the volume to Keeper")?;
            }
            for database in databases {
                info!(database, "registering the database in Keeper");
                registration::register(&self.client, &by_hand.data_dir, database, &self.config.interserver_host)
                    .await
                    .with_context(|| format!("cannot register {database} in Keeper"))?;
            }
            registration::clear_pending(&by_hand.data_dir)?;
            info!("starting the server again: it takes a database as registered at its start");
        } else {
            // This start cannot write to Keeper (server_config.rs).
            registration::mark_pending(&by_hand.data_dir)?;
            info!("a database is not registered in Keeper: starting the server again to register it");
        }
        self.state.restarting.store(true, Ordering::Relaxed);
        by_hand.restart.notify_one();
        Ok(())
    }

    async fn pass(&self) -> Result<()> {
        if self.state.restarting.load(Ordering::Relaxed) {
            return Ok(());
        }
        let local = self.local_databases().await?;
        let mut in_keeper = self.databases_in_keeper().await?;
        for database in self.left_out(&local, &in_keeper).await? {
            in_keeper.remove(&database);
        }
        let made_here = self.in_place.as_ref().map(|in_place| in_place::pending(&in_place.data_dir));
        let actions = plan(
            &local,
            &in_keeper,
            self.config.database.as_deref(),
            self.config.join_only,
            made_here.as_ref(),
        );
        if let Some(by_hand) = &self.by_hand {
            let unregistered: Vec<&str> = actions
                .iter()
                .filter_map(|action| match action {
                    Action::Register(database) => Some(database.as_str()),
                    Action::Create { .. } | Action::ConvertInPlace(_) => None,
                })
                .collect();
            if !unregistered.is_empty() {
                // Whatever else there is to do waits for the next start.
                return self.register_by_hand(by_hand, &unregistered).await;
            }
            if registration::is_pending(&by_hand.data_dir) {
                // Nothing was left to register: the next start does not
                // need to write to Keeper.
                registration::clear_pending(&by_hand.data_dir)?;
            }
        }
        for action in &actions {
            if let Action::Create { database, .. } = action {
                if in_keeper.contains(database) {
                    self.forget_lost_volume(database).await?;
                }
            }
            match action {
                // A database that cannot be converted now does not hold back
                // the rest of the pass: the other databases, and what
                // `/health` reads.
                Action::ConvertInPlace(database) => {
                    if let Err(e) = self.apply(action).await {
                        self.say_once("convert", database, format!("{e:#}"));
                    }
                }
                _ => self.apply(action).await?,
            }
        }
        if let Some(in_place) = &self.in_place {
            for database in in_place::pending(&in_place.data_dir) {
                if let Err(e) = self.finish_made_here(in_place, &database).await {
                    self.say_once("convert", &database, format!("{e:#}"));
                }
            }
        }

        let local = if actions.is_empty() { local } else { self.local_databases().await? };
        let joined = match self.config.database.as_deref() {
            Some(wanted) => local.iter().any(|d| d.name == wanted && d.engine == "Replicated"),
            None => true,
        };
        self.state.joined.store(joined, Ordering::Relaxed);
        if joined {
            // What `/health` reads does not wait on a remark.
            if let Err(e) = self.name_tables_that_stay_local().await {
                debug!(error = %format!("{e:#}"), "could not list the tables that do not replicate");
            }
        }
        if joined && !self.state.has_tables.load(Ordering::Relaxed) {
            let listed = self.tables_in_keeper(&in_keeper).await?;
            let local = self.local_databases().await?;
            self.state
                .has_tables
                .store(has_every_table(&local, &listed), Ordering::Relaxed);
        }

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
                    // Keeper may still be electing: quiet at first. A large
                    // table takes its time to convert, too.
                    if failures == 10 || failures.is_multiple_of(60) {
                        error!(error = %format!("{e:#}"), "replication pass keeps failing");
                    }
                }
            }
            let ready = self.state.ready().is_ok();
            // A conversion in place is finished at the next pass: soon.
            let converting = self
                .in_place
                .as_ref()
                .is_some_and(|in_place| !in_place::pending(&in_place.data_dir).is_empty());
            tokio::time::sleep(Duration::from_secs(if ready && !converting { 15 } else { 2 })).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_is_behind_unless_keeper_says_its_log_is_applied() {
        assert!(log_is_applied("7\t7\n"));
        assert!(log_is_applied("7\t9\n"));
        assert!(!log_is_applied("7\t6\n"));
        // The replica is not registered, or the database is not in Keeper.
        assert!(!log_is_applied("7\t\\N\n"));
        assert!(!log_is_applied("\\N\t\\N\n"));
        assert!(!log_is_applied(""));
    }

    #[test]
    fn the_first_replica_lags_while_any_table_or_database_does() {
        assert_eq!(lag_reason(0, 0), None);
        assert_eq!(lag_reason(2, 0).as_deref(), Some("2 table(s) behind the other replicas"));
        assert_eq!(lag_reason(0, 1).as_deref(), Some("1 database(s) behind the other replicas"));
        assert_eq!(
            lag_reason(1, 1).as_deref(),
            Some("1 table(s) and 1 database(s) behind the other replicas")
        );
    }

    fn db(name: &str, engine: &str, tables: u64) -> LocalDatabase {
        LocalDatabase { name: name.into(), engine: engine.into(), tables }
    }

    fn keeper(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    const TABLE: &str = "ATTACH TABLE _ UUID '3882fe35-3115-4cc7-abff-826077fd6958'\n(\n    `id` UInt64\n)\nENGINE = ReplacingMergeTree\nORDER BY id\n";

    #[test]
    fn a_lost_volume_is_looked_for_where_each_table_registered_it() {
        let macros = vec![
            ("shard".to_string(), "1".to_string()),
            ("replica".to_string(), "svc-1".to_string()),
        ];
        let uuid = "97bbdd93-3807-4c46-b230-0123834ec492";
        let table = |engine: &str| format!("ATTACH TABLE _ UUID '{uuid}'\n(\n    `x` UInt8\n)\nENGINE = {engine}\nORDER BY x\n");
        let found = |listed_as: &str, engine: &str| table_registration("app", listed_as, &table(engine), &macros);
        let by_uuid = Some((format!("/clickhouse/tables/{uuid}/1/replicas"), "svc-1".to_string()));

        assert_eq!(database_replica("svc-1"), "1|svc-1");
        // The server's own path, written out or left to it.
        assert_eq!(found("t", "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')"), by_uuid);
        assert_eq!(found("t", "ReplicatedMergeTree"), by_uuid);
        assert_eq!(found("t", "ReplicatedReplacingMergeTree(ver)"), by_uuid);
        // A path and a name of the user's (kept as written up to 24.8).
        assert_eq!(
            found("my%2Etable", "ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}/', 'r\\'1')"),
            Some(("/clickhouse/tables/1/app/my.table/replicas".to_string(), "r'1".to_string()))
        );
        // Not replicated, a macro nobody declares, a view over its inner table.
        assert_eq!(found("t", "MergeTree"), None);
        assert_eq!(found("t", "ReplicatedMergeTree('/x/{cluster}/{table}', '{replica}')"), None);
        assert_eq!(
            table_registration(
                "app",
                "mv",
                &format!("ATTACH MATERIALIZED VIEW _ UUID '{uuid}' TO INNER UUID '{uuid}'\n(\n    `x` UInt8\n)\nENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{{uuid}}/{{shard}}', '{{replica}}')\nORDER BY x\nAS SELECT 1\n"),
                &macros
            ),
            None
        );
    }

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
    fn a_replicated_engine_loses_its_prefix_and_its_keeper_arguments() {
        let plain = |engine: &str| {
            plain_engine(&format!("ATTACH TABLE _ UUID 'x'\n(\n    `id` UInt64\n)\n{engine}\nORDER BY id\n"))
                .map(|sql| sql.map(|sql| sql.lines().nth(4).unwrap().to_string()))
        };
        assert_eq!(
            plain("ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')").unwrap(),
            Some("ENGINE = MergeTree()".into())
        );
        assert_eq!(
            plain("ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver)").unwrap(),
            Some("ENGINE = ReplacingMergeTree(ver)".into())
        );
        assert_eq!(
            plain(r"ENGINE = ReplicatedSummingMergeTree('/it\'s, (odd)/{shard}', '{replica}', (a, b))").unwrap(),
            Some("ENGINE = SummingMergeTree((a, b))".into())
        );
        assert_eq!(plain("ENGINE = MergeTree").unwrap(), None);
        assert_eq!(plain("ENGINE = Log").unwrap(), None);
        // Not what ClickHouse writes: left alone, loudly.
        assert!(plain("ENGINE = ReplicatedMergeTree").is_err());
        assert!(plain("ENGINE = ReplicatedMergeTree('/only-a-path')").is_err());
        assert!(plain("ENGINE = ReplicatedMergeTree(path, replica)").is_err());
    }

    #[test]
    fn a_plain_engine_gets_the_prefix_and_the_keeper_arguments() {
        let replicated = |engine: &str| {
            replicated_table(&format!("ATTACH TABLE _ UUID 'x'\n(\n    `id` UInt64\n)\n{engine}\nORDER BY id\n"))
                .map(|sql| sql.and_then(|sql| sql.lines().find(|l| l.starts_with("ENGINE = ")).map(str::to_string)))
        };
        assert_eq!(
            replicated("ENGINE = MergeTree").unwrap(),
            Some("ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')".into())
        );
        assert_eq!(
            replicated("ENGINE = MergeTree()").unwrap(),
            Some("ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')".into())
        );
        assert_eq!(
            replicated("ENGINE = ReplacingMergeTree(ver)").unwrap(),
            Some("ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver)".into())
        );
        assert_eq!(
            replicated("ENGINE = SummingMergeTree((a, b))").unwrap(),
            Some("ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', (a, b))".into())
        );
        assert_eq!(replicated("ENGINE = ReplicatedMergeTree('/p', '{replica}')").unwrap(), None);
        assert_eq!(replicated("ENGINE = Log").unwrap(), None);
        assert!(replicated("ENGINE = Odd_MergeTree(x)").is_err());
        assert_eq!(
            replicated_table("ATTACH MATERIALIZED VIEW _ UUID 'a' TO INNER UUID 'b'\n(\n)\nENGINE = SummingMergeTree\nORDER BY k\n").unwrap(),
            None
        );
    }

    #[test]
    fn the_rewrite_and_the_way_back_are_each_others_inverse() {
        for engine in ["ENGINE = MergeTree()", "ENGINE = ReplacingMergeTree(ver)", "ENGINE = SummingMergeTree((a, b))"] {
            let plain = format!("ATTACH TABLE _ UUID 'x'\n(\n    `id` UInt64\n)\n{engine}\nORDER BY id\n");
            let replicated = replicated_table(&plain).unwrap().unwrap();
            assert_eq!(plain_engine(&replicated).unwrap(), Some(plain));
        }
    }

    #[test]
    fn only_a_server_from_24_2_is_left_the_conversion() {
        assert_eq!(TableConversion::for_release(Some((24, 2))), TableConversion::Flag);
        assert_eq!(TableConversion::for_release(Some((26, 11))), TableConversion::Flag);
        assert_eq!(TableConversion::for_release(None), TableConversion::Flag);
        assert_eq!(TableConversion::for_release(Some((24, 1))), TableConversion::Rewrite);
        assert_eq!(TableConversion::for_release(Some((23, 3))), TableConversion::Rewrite);
    }

    #[test]
    fn before_the_flag_a_standalone_volume_gets_its_engines_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let uuid = "3882fe35-3115-4cc7-abff-826077fd6958";
        std::fs::create_dir_all(data.join("metadata/app")).unwrap();
        std::fs::create_dir_all(data.join("store/388").join(uuid).join("detached/mine")).unwrap();
        std::fs::write(
            data.join("metadata/app.sql"),
            "ATTACH DATABASE _ UUID 'a550663f-5c5c-4d86-8270-306ea676d8c9'\nENGINE = Atomic\n",
        )
        .unwrap();
        std::fs::write(data.join("metadata/app/events.sql"), TABLE).unwrap();
        std::fs::write(data.join("metadata/app/small.sql"), "ATTACH TABLE _ UUID 'x'\nENGINE = Log\n").unwrap();

        assert_eq!(convert_offline(data, TableConversion::Rewrite).unwrap(), vec!["app"]);

        let events = std::fs::read_to_string(data.join("metadata/app/events.sql")).unwrap();
        assert!(events.contains(
            "\nENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')\n"
        ));
        assert!(events.starts_with(&format!("ATTACH TABLE _ UUID '{uuid}'")));
        assert!(!data.join("store/388").join(uuid).join(CONVERT_FLAG).exists());
        // Recorded for conversion.rs, with what was in detached/ before.
        let recorded = conversion::read(data);
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].uuid, uuid);
        assert!(recorded[0].kept.contains("mine"));
        assert_eq!(
            std::fs::read_to_string(data.join("metadata/app/small.sql")).unwrap(),
            "ATTACH TABLE _ UUID 'x'\nENGINE = Log\n"
        );
        assert!(convert_offline(data, TableConversion::Rewrite).unwrap().is_empty());
        // The way back gives the table its plain engine again.
        assert_eq!(revert_offline(data).unwrap(), vec!["app"]);
        assert!(std::fs::read_to_string(data.join("metadata/app/events.sql")).unwrap().contains("\nENGINE = ReplacingMergeTree()\n"));
    }

    #[test]
    fn a_replicated_volume_is_made_standalone_again() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let uuid = "3882fe35-3115-4cc7-abff-826077fd6958";
        std::fs::create_dir_all(data.join("metadata/app")).unwrap();
        std::fs::create_dir_all(data.join("metadata/broken")).unwrap();
        std::fs::create_dir_all(data.join("store/388").join(uuid)).unwrap();
        let database = |name: &str| {
            format!("ATTACH DATABASE _ UUID 'a550663f-5c5c-4d86-8270-306ea676d8c9'\nENGINE = {}\n", replicated_engine(name))
        };
        std::fs::write(data.join("metadata/app.sql"), database("app")).unwrap();
        std::fs::write(data.join("metadata/broken.sql"), database("broken")).unwrap();
        std::fs::write(data.join("metadata/system.sql"), "ATTACH DATABASE _ UUID 'b'\nENGINE = Atomic\n").unwrap();
        let replicated = "ATTACH TABLE _ UUID 'x'\n(\n    `id` UInt64\n)\nENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')\nORDER BY id\n";
        std::fs::write(data.join("metadata/app/events.sql"), replicated).unwrap();
        std::fs::write(data.join("metadata/app/view.sql"), "ATTACH VIEW _ UUID 'y'\nAS SELECT 1\n").unwrap();
        // A table flagged for a conversion that never ran.
        std::fs::write(data.join("metadata/app/pending.sql"), TABLE).unwrap();
        std::fs::write(data.join("store/388").join(uuid).join(CONVERT_FLAG), b"").unwrap();
        // A database that was never replicated, holding a table that is and
        // one whose conversion died after the rewrite, flag still there.
        let other = "4c49968d-494f-4baf-b7e2-e457ee67e144";
        std::fs::create_dir_all(data.join("metadata/plain")).unwrap();
        std::fs::create_dir_all(data.join("store/4c4").join(other)).unwrap();
        std::fs::write(data.join("metadata/plain.sql"), "ATTACH DATABASE _ UUID 'c'\nENGINE = Atomic\n").unwrap();
        std::fs::write(data.join("metadata/plain/halfway.sql"), replicated.replace("UUID 'x'", &format!("UUID '{other}'"))).unwrap();
        std::fs::write(data.join("store/4c4").join(other).join(CONVERT_FLAG), b"").unwrap();
        std::fs::write(data.join("metadata/broken/odd.sql"), "ATTACH TABLE _ UUID 'z'\n(\n)\nENGINE = ReplicatedMergeTree\n").unwrap();

        let error = revert_offline(data).unwrap_err();
        assert!(format!("{error:#}").contains("odd.sql"), "{error:#}");
        // The database with a table that does not read as expected is untouched.
        assert_eq!(std::fs::read_to_string(data.join("metadata/broken.sql")).unwrap(), database("broken"));

        std::fs::remove_file(data.join("metadata/broken/odd.sql")).unwrap();
        let mut reverted = revert_offline(data).unwrap();
        reverted.sort();
        // `app` and `plain` may or may not have been done before the error,
        // by directory order.
        assert!(reverted.contains(&"broken".to_string()));
        assert_eq!(
            std::fs::read_to_string(data.join("metadata/app.sql")).unwrap(),
            "ATTACH DATABASE _ UUID 'a550663f-5c5c-4d86-8270-306ea676d8c9'\nENGINE = Atomic\n"
        );
        assert!(std::fs::read_to_string(data.join("metadata/app/events.sql")).unwrap().contains("\nENGINE = MergeTree()\n"));
        assert_eq!(std::fs::read_to_string(data.join("metadata/app/pending.sql")).unwrap(), TABLE);
        assert!(!data.join("store/388").join(uuid).join(CONVERT_FLAG).exists());
        assert!(std::fs::read_to_string(data.join("metadata/plain/halfway.sql")).unwrap().contains("\nENGINE = MergeTree()\n"));
        assert!(!data.join("store/4c4").join(other).join(CONVERT_FLAG).exists());
        assert_eq!(std::fs::read_to_string(data.join("metadata/plain.sql")).unwrap(), "ATTACH DATABASE _ UUID 'c'\nENGINE = Atomic\n");
        // Nothing left to do.
        assert!(revert_offline(data).unwrap().is_empty());
    }

    #[test]
    fn a_table_dropped_a_moment_ago_is_made_standalone_too() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::create_dir_all(data.join("metadata_dropped")).unwrap();
        let replicated = "ATTACH TABLE _ UUID 'x'\n(\n    `id` UInt64\n)\nENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')\nORDER BY id\n";
        let dropped = data.join("metadata_dropped/app.events.3882fe35-3115-4cc7-abff-826077fd6958.sql");
        std::fs::write(&dropped, replicated).unwrap();
        // One that was never replicated, and one that does not read as expected.
        let plain = data.join("metadata_dropped/app.small.4c49968d-494f-4baf-b7e2-e457ee67e144.sql");
        std::fs::write(&plain, TABLE).unwrap();
        let odd = data.join("metadata_dropped/app.odd.a550663f-5c5c-4d86-8270-306ea676d8c9.sql");
        std::fs::write(&odd, "ATTACH TABLE _ UUID 'z'\n(\n)\nENGINE = ReplicatedMergeTree\n").unwrap();

        // No database left to change, and the odd file stops nothing.
        assert!(revert_offline(data).unwrap().is_empty());
        assert_eq!(
            std::fs::read_to_string(&dropped).unwrap(),
            "ATTACH TABLE _ UUID 'x'\n(\n    `id` UInt64\n)\nENGINE = MergeTree()\nORDER BY id\n"
        );
        assert_eq!(std::fs::read_to_string(&plain).unwrap(), TABLE);
        assert_eq!(std::fs::read_to_string(&odd).unwrap(), "ATTACH TABLE _ UUID 'z'\n(\n)\nENGINE = ReplicatedMergeTree\n");
    }

    #[test]
    fn a_materialized_view_is_not_flagged_for_its_inner_table() {
        assert!(!needs_table_conversion("ATTACH MATERIALIZED VIEW _ UUID 'a' TO INNER UUID 'b'\n(\n)\nENGINE = SummingMergeTree\nORDER BY k\n"));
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

        assert_eq!(convert_offline(data, TableConversion::Flag).unwrap(), vec!["app"]);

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
        assert!(convert_offline(data, TableConversion::Flag).unwrap().is_empty());
    }

    #[test]
    fn a_node_has_its_tables_once_every_database_in_keeper_has_them_here() {
        let listed = vec![("railway".to_string(), 3), ("default".to_string(), 1)];
        // The databases are here, their tables are not yet.
        assert!(!has_every_table(&[db("railway", "Replicated", 0), db("default", "Replicated", 1)], &listed));
        // One database Keeper knows is not here at all.
        assert!(!has_every_table(&[db("railway", "Replicated", 3)], &listed));
        // Not replicated here: its tables are not the cluster's.
        assert!(!has_every_table(&[db("railway", "Atomic", 3), db("default", "Replicated", 1)], &listed));
        assert!(has_every_table(&[db("railway", "Replicated", 3), db("default", "Replicated", 1)], &listed));
        // Nothing registered yet: nothing to wait for.
        assert!(has_every_table(&[], &[]));
    }

    #[test]
    fn a_replica_is_not_ready_while_its_server_is_restarted() {
        let state = ReplicationState::default();
        for flag in [&state.joined, &state.has_tables, &state.caught_up] {
            flag.store(true, Ordering::Relaxed);
        }
        assert_eq!(state.ready(), Ok(()));
        state.restarting.store(true, Ordering::Relaxed);
        assert_eq!(state.ready(), Err("registering the databases"));
    }

    #[test]
    fn a_replica_is_not_ready_before_it_has_its_tables() {
        let state = ReplicationState::default();
        assert_eq!(state.ready(), Err("joining the cluster"));
        state.joined.store(true, Ordering::Relaxed);
        assert_eq!(state.ready(), Err("receiving the tables"));
        state.has_tables.store(true, Ordering::Relaxed);
        assert_eq!(state.ready(), Err("replica is behind"));
        state.caught_up.store(true, Ordering::Relaxed);
        assert_eq!(state.ready(), Ok(()));
    }

    #[test]
    fn the_registering_node_registers_and_creates() {
        let local = [db("app", "Replicated", 3), db("default", "Atomic", 0)];
        assert_eq!(
            plan(&local, &keeper(&[]), Some("railway"), false, None),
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
        assert!(plan(&local, &keeper(&[]), Some("railway"), true, None).is_empty());
        assert_eq!(
            plan(&local, &keeper(&["default", "railway"]), Some("railway"), true, None),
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
        assert!(plan(&local, &known, Some("railway"), false, None).is_empty());
        assert!(plan(&local, &known, Some("railway"), true, None).is_empty());
    }

    #[test]
    fn a_database_made_later_is_converted_where_it_stands_on_any_replica() {
        let none = BTreeSet::new();
        let known = keeper(&["default", "railway"]);
        let local = [
            db("default", "Replicated", 0),
            db("railway", "Replicated", 4),
            db("later", "Atomic", 2),
            db("empty", "Atomic", 0),
            db("my-db", "Atomic", 1),
            db("old", "Ordinary", 1),
        ];
        let in_place = vec![Action::ConvertInPlace("later".into()), Action::ConvertInPlace("empty".into())];
        // Nothing is dropped to be created again, the empty one included.
        assert_eq!(plan(&local, &known, Some("railway"), false, Some(&none)), in_place);
        assert_eq!(plan(&local, &known, Some("railway"), true, Some(&none)), in_place);
        // A server that cannot: the first replica drops and creates the
        // empty one, as before, and the rest waits for a start.
        assert_eq!(
            plan(&local, &known, Some("railway"), false, None),
            vec![Action::Create { database: "empty".into(), drop_first: true }]
        );
        assert!(plan(&local, &known, Some("railway"), true, None).is_empty());
    }

    #[test]
    fn the_databases_a_node_is_born_with_are_never_converted_in_place() {
        let none = BTreeSet::new();
        let local = [db("default", "Atomic", 0), db("railway", "Atomic", 0)];
        // The first replica creates them, as before.
        assert_eq!(
            plan(&local, &keeper(&[]), Some("railway"), false, Some(&none)),
            vec![
                Action::Create { database: "default".into(), drop_first: true },
                Action::Create { database: "railway".into(), drop_first: true },
            ]
        );
        // A replica that only joins waits for the first to bring them.
        assert!(plan(&local, &keeper(&[]), Some("railway"), true, Some(&none)).is_empty());
    }

    #[test]
    fn a_database_another_replica_holds_is_not_converted_here() {
        let none = BTreeSet::new();
        let local = [db("later", "Atomic", 2)];
        assert!(plan(&local, &keeper(&["later"]), None, false, Some(&none)).is_empty());
        assert!(plan(&local, &keeper(&["later"]), None, true, Some(&none)).is_empty());
    }

    #[test]
    fn a_joining_replica_registers_only_what_it_converted_itself() {
        let local = [db("later", "Replicated", 2), db("other", "Replicated", 1)];
        let made: BTreeSet<String> = ["later".to_string()].into();
        assert_eq!(
            plan(&local, &keeper(&[]), None, true, Some(&made)),
            vec![Action::Register("later".into())]
        );
        assert!(plan(&local, &keeper(&[]), None, true, Some(&BTreeSet::new())).is_empty());
        assert!(plan(&local, &keeper(&[]), None, true, None).is_empty());
    }

    fn ids(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs.iter().map(|(name, id)| (name.to_string(), id.to_string())).collect()
    }

    #[test]
    fn a_database_dropped_here_is_not_created_again() {
        let mut held = BTreeMap::new();
        let known = ids(&[("app", "7"), ("extra", "9")]);
        let with_both = [db("app", "Replicated", 2), db("extra", "Replicated", 1)];
        assert!(dropped_here(&with_both, &known, &mut held, Some("app")).is_empty());
        assert_eq!(held, known);

        // Dropped here, still registered for a replica that is stopped.
        let without = [db("app", "Replicated", 2)];
        assert_eq!(dropped_here(&without, &known, &mut held, Some("app")), keeper(&["extra"]));
        assert_eq!(held, known);

        // Dropped everywhere and made again on another replica: a new id.
        let made_again = ids(&[("app", "7"), ("extra", "12")]);
        assert!(dropped_here(&without, &made_again, &mut held, Some("app")).is_empty());
    }

    #[test]
    fn a_replica_that_never_had_a_database_creates_it() {
        let mut held = BTreeMap::new();
        let known = ids(&[("app", "7"), ("extra", "9")]);
        assert!(dropped_here(&[], &known, &mut held, Some("app")).is_empty());
        assert!(held.is_empty());
    }

    #[test]
    fn the_configured_database_is_always_created() {
        let mut held = ids(&[("app", "7")]);
        assert!(dropped_here(&[], &ids(&[("app", "7")]), &mut held, Some("app")).is_empty());
        assert_eq!(dropped_here(&[], &ids(&[("app", "7")]), &mut held, None), keeper(&["app"]));
    }

    #[test]
    fn the_record_forgets_a_database_keeper_no_longer_lists() {
        let mut held = ids(&[("app", "7"), ("gone", "9")]);
        dropped_here(&[db("app", "Replicated", 0)], &ids(&[("app", "7")]), &mut held, Some("app"));
        assert_eq!(held, ids(&[("app", "7")]));
    }

    fn lacking(entries: &[(&str, &str, &[&str])]) -> Lacking {
        entries
            .iter()
            .map(|(name, id, up)| (name.to_string(), (id.to_string(), keeper(up))))
            .collect()
    }

    /// `not_yet` at each of `passes`: the seconds since the first pass, and
    /// what that pass finds. The answer of each.
    fn passes(passes: &[(u64, Lacking)]) -> Vec<BTreeSet<String>> {
        let start = Instant::now();
        let mut held = Held::new();
        passes
            .iter()
            .map(|(seconds, found)| not_yet(found, &mut held, start + Duration::from_secs(*seconds)))
            .collect()
    }

    #[test]
    fn a_database_never_had_is_created_once_a_replica_has_held_it_long_enough() {
        let extra = lacking(&[("extra", "9", &["1|a", "1|b"])]);
        let answers = passes(&[(0, extra.clone()), (15, extra.clone()), (30, extra.clone()), (45, extra.clone())]);
        assert_eq!(answers, [keeper(&["extra"]), keeper(&["extra"]), keeper(&["extra"]), keeper(&[])]);
    }

    #[test]
    fn passes_in_a_row_do_not_stand_for_time() {
        // Two seconds apart, as they come while the replica is behind.
        let extra = lacking(&[("extra", "9", &["1|b"])]);
        let answers = passes(&[(0, extra.clone()), (2, extra.clone()), (4, extra.clone()), (6, extra.clone())]);
        assert!(answers.iter().all(|waiting| waiting == &keeper(&["extra"])));
    }

    #[test]
    fn a_drop_on_its_way_through_the_cluster_is_not_undone() {
        // Dropped here, not yet on the two others; then on one of them; then
        // Keeper no longer lists it, and nothing was created.
        let answers = passes(&[
            (0, lacking(&[("quick", "9", &["1|b", "1|c"])])),
            (15, lacking(&[("quick", "9", &["1|c"])])),
            (30, Lacking::new()),
        ]);
        assert_eq!(answers, [keeper(&["quick"]), keeper(&["quick"]), keeper(&[])]);
    }

    #[test]
    fn a_replica_that_holds_it_later_does_not_start_the_wait_again() {
        // The second replica picks the database up from the first; the third
        // goes by the first, which has held it all along.
        let answers = passes(&[
            (0, lacking(&[("extra", "9", &["1|a"])])),
            (30, lacking(&[("extra", "9", &["1|a", "1|b"])])),
            (45, lacking(&[("extra", "9", &["1|a", "1|b"])])),
        ]);
        assert_eq!(answers, [keeper(&["extra"]), keeper(&["extra"]), keeper(&[])]);
    }

    #[test]
    fn a_database_only_a_stopped_replica_holds_is_not_created() {
        let stopped = lacking(&[("brief", "9", &[])]);
        // That replica is back at 120 s: it runs the DROP it missed long
        // before it has been up for the wait.
        let back = lacking(&[("brief", "9", &["1|c"])]);
        let answers = passes(&[(0, stopped.clone()), (60, stopped.clone()), (120, back.clone()), (135, back.clone())]);
        assert!(answers.iter().all(|waiting| waiting == &keeper(&["brief"])));
    }

    #[test]
    fn a_replica_that_is_gone_is_not_one_that_holds_it() {
        // Keeper keeps its session for 30 s, then it no longer counts as up.
        let dying = lacking(&[("brief", "9", &["1|c"])]);
        let dead = lacking(&[("brief", "9", &[])]);
        let answers = passes(&[(0, dying.clone()), (15, dying.clone()), (30, dying.clone()), (45, dead.clone())]);
        assert!(answers.iter().all(|waiting| waiting == &keeper(&["brief"])));
    }

    #[test]
    fn a_replica_that_was_away_starts_its_time_again() {
        let up = lacking(&[("extra", "9", &["1|a"])]);
        let down = lacking(&[("extra", "9", &[])]);
        let answers = passes(&[(0, up.clone()), (30, down), (45, up.clone()), (60, up.clone()), (85, up.clone())]);
        assert_eq!(answers[3], keeper(&["extra"]));
        assert_eq!(answers[4], keeper(&[]));
    }

    #[test]
    fn a_database_made_again_under_a_new_id_waits_again() {
        let answers = passes(&[
            (0, lacking(&[("extra", "9", &["1|a"])])),
            (30, lacking(&[("extra", "12", &["1|a"])])),
            (45, lacking(&[("extra", "12", &["1|a"])])),
            (70, lacking(&[("extra", "12", &["1|a"])])),
        ]);
        assert_eq!(answers, [keeper(&["extra"]), keeper(&["extra"]), keeper(&["extra"]), keeper(&[])]);
    }

    #[test]
    fn a_database_with_tables_is_never_dropped() {
        let local = [db("legacy", "Atomic", 2)];
        assert!(plan(&local, &keeper(&["legacy"]), None, false, None).is_empty());
        assert!(plan(&local, &keeper(&["legacy"]), None, true, None).is_empty());
    }
}
