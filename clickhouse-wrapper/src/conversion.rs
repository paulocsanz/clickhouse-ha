//! Finishing a table conversion the server was stopped in the middle of.
//!
//! The server converts a flagged `MergeTree` table in two steps. While it
//! loads the table it rewrites the engine; then it removes the flag, moves
//! every part of the table to `detached/`, registers the table in Keeper and
//! attaches the parts back one by one. The second step is as long as the
//! table has parts, and the server does not resume it: stopped there, it
//! comes back with a replicated table that holds only the parts attached so
//! far, writable, and nothing says the rest sits in `detached/`
//! (ClickHouse issues 111612 and 111628, closed as intended behaviour).
//!
//! So the wrapper keeps its own record. Before a table is flagged, its UUID
//! and the names already in its `detached/` directory go into a file on the
//! volume. A table leaves the file only once the flag is gone, the table is
//! writable and nothing of its own is left in `detached/`. Until the file is
//! empty `/health` answers 503.
//!
//! At a start that finds a recorded table with its flag already gone, the
//! server will not finish the job, and the wrapper does: the part caught
//! mid-attach gets its name back before the server starts; once the server
//! answers, a table that never reached Keeper is registered with
//! `SYSTEM RESTORE REPLICA`, and every part left in `detached/` that was not
//! there before the conversion is attached. The same holds when replication
//! was turned off again in between: the parts go back into the plain table.
//!
//! Before 24.2 the server has no flag and converts nothing. The wrapper
//! rewrites the engine itself (replication.rs) and records the table the same
//! way; the table then is, from its first start, what a flagged one is after
//! a stop before Keeper: replicated on the volume, unknown to Keeper,
//! read-only. The same statement registers it, and a stop in the middle of
//! that is finished the same way.

use crate::client::Client;
use anyhow::{Context, Result};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};

pub const CONVERT_FLAG: &str = "convert_to_replicated";
const PENDING_FILE: &str = "railway-conversions-pending";
/// What the server calls a part while it attaches it.
const ATTACHING_PREFIX: &str = "attaching_";
/// What the server calls a part it left out of an attach because another
/// part holds its rows.
const IGNORED_PREFIX: &str = "ignored_";

/// A table whose conversion was asked for and is not known to be complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pending {
    pub uuid: String,
    /// Names in `detached/` the conversion does not owe the table: what was
    /// there before (the user's, left alone), and the table's outdated parts
    /// (see [`outdated_parts`]), under the two names the server gives them.
    pub kept: BTreeSet<String>,
}

/// A recorded table at this start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unfinished {
    pub pending: Pending,
    /// The flag is still there: the server converts the table in this run.
    pub server_converts: bool,
}

fn is_uuid(text: &str) -> bool {
    text.len() == 36 && text.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

/// A part name the wrapper will put in a query and in a path.
fn is_part_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn parse(text: &str) -> Vec<Pending> {
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            let uuid = fields.next().filter(|u| is_uuid(u))?;
            let kept = fields
                .next()
                .unwrap_or_default()
                .split(',')
                .filter(|name| !name.is_empty())
                .map(str::to_string)
                .collect();
            Some(Pending { uuid: uuid.to_string(), kept })
        })
        .collect()
}

fn render(pending: &[Pending]) -> String {
    pending
        .iter()
        .map(|p| format!("{}\t{}\n", p.uuid, p.kept.iter().cloned().collect::<Vec<_>>().join(",")))
        .collect()
}

pub fn read(data_dir: &Path) -> Vec<Pending> {
    std::fs::read_to_string(data_dir.join(PENDING_FILE))
        .map(|text| parse(&text))
        .unwrap_or_default()
}

fn write(data_dir: &Path, pending: &[Pending]) -> Result<()> {
    let path = data_dir.join(PENDING_FILE);
    if pending.is_empty() {
        return match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(e).with_context(|| format!("failed to remove {}", path.display()))
            }
            _ => Ok(()),
        };
    }
    let tmp = data_dir.join(format!("{PENDING_FILE}.tmp"));
    std::fs::write(&tmp, render(pending)).with_context(|| format!("failed to write {}", tmp.display()))?;
    std::fs::File::open(&tmp).and_then(|f| f.sync_all()).ok();
    std::fs::rename(&tmp, &path).with_context(|| format!("failed to replace {}", path.display()))
}

pub fn table_dir(data_dir: &Path, uuid: &str) -> PathBuf {
    data_dir.join("store").join(&uuid[..3]).join(uuid)
}

fn detached_names(table_dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(table_dir.join("detached"))
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|entry| entry.file_name().into_string().ok())
                .collect()
        })
        .unwrap_or_default()
}

/// `<partition>_<min block>_<max block>_<level>[_<mutation>]`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PartInfo<'a> {
    partition: &'a str,
    min_block: i64,
    max_block: i64,
    level: u32,
    mutation: i64,
}

fn part_info(name: &str) -> Option<PartInfo<'_>> {
    let fields: Vec<&str> = name.split('_').collect();
    let (partition, numbers) = match fields.as_slice() {
        [partition, numbers @ ..] if (3..=4).contains(&numbers.len()) => (*partition, numbers),
        _ => return None,
    };
    if partition.is_empty() {
        return None;
    }
    Some(PartInfo {
        partition,
        min_block: numbers[0].parse().ok()?,
        max_block: numbers[1].parse().ok()?,
        level: numbers[2].parse().ok()?,
        mutation: numbers.get(3).map_or(Some(0), |m| m.parse().ok())?,
    })
}

/// The parts another part of the same listing holds the rows of: what a
/// merge or a mutation replaced, kept on disk for a few minutes. The server's
/// own rule for one part covering another.
fn outdated_parts(names: &BTreeSet<String>) -> BTreeSet<String> {
    let parts: Vec<(&String, PartInfo)> = names
        .iter()
        .filter_map(|name| Some((name, part_info(name)?)))
        .collect();
    parts
        .iter()
        .filter(|(_, part)| {
            parts.iter().any(|(_, other)| {
                other != part
                    && other.partition == part.partition
                    && other.min_block <= part.min_block
                    && other.max_block >= part.max_block
                    && other.level >= part.level
                    && other.mutation >= part.mutation
            })
        })
        .map(|(name, _)| (*name).clone())
        .collect()
}

fn part_names(table_dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(table_dir)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| entry.path().is_dir())
                .filter_map(|entry| entry.file_name().into_string().ok())
                .collect()
        })
        .unwrap_or_default()
}

/// What `detached/` may hold after the conversion without the table missing
/// rows. The conversion moves every part to `detached/` and attaches the
/// current ones; the outdated ones stay there, under their own name before
/// 26 and as `ignored_<name>` since. Without this the wrapper would wait for
/// them for ever, or attach them and bring back rows a mutation deleted.
fn not_owed(table_dir: &Path) -> BTreeSet<String> {
    let mut kept = detached_names(table_dir);
    for part in outdated_parts(&part_names(table_dir)) {
        kept.insert(format!("{IGNORED_PREFIX}{part}"));
        kept.insert(part);
    }
    kept
}

/// Record a table about to be flagged. Called before the flag is written: a
/// stop in between leaves a record for a table that converts later or never,
/// and either way it is cleared at the first check.
pub fn note(data_dir: &Path, uuid: &str) -> Result<()> {
    let mut pending = read(data_dir);
    if pending.iter().any(|p| p.uuid == uuid) {
        return Ok(());
    }
    pending.push(Pending {
        uuid: uuid.to_string(),
        kept: not_owed(&table_dir(data_dir, uuid)),
    });
    write(data_dir, &pending)
}

/// Whether a table with this UUID is still declared on the volume.
fn is_declared(data_dir: &Path, uuid: &str) -> bool {
    let needle = format!("UUID '{uuid}'");
    let Ok(databases) = std::fs::read_dir(data_dir.join("metadata")) else {
        return false;
    };
    databases.flatten().filter(|d| d.path().is_dir()).any(|database| {
        std::fs::read_dir(database.path()).is_ok_and(|tables| {
            tables.flatten().any(|table| {
                table.path().extension().and_then(|e| e.to_str()) == Some("sql")
                    && std::fs::read_to_string(table.path())
                        .is_ok_and(|sql| sql.lines().next().is_some_and(|first| first.contains(&needle)))
            })
        })
    })
}

/// Give the part the server was attaching its name back, so that it can be
/// attached like the others. Left alone when a part of that name exists.
fn restore_attaching(table_dir: &Path) -> Result<usize> {
    let detached = table_dir.join("detached");
    let mut restored = 0;
    for name in detached_names(table_dir) {
        let Some(part) = name.strip_prefix(ATTACHING_PREFIX) else {
            continue;
        };
        if !is_part_name(part) || detached.join(part).exists() || table_dir.join(part).exists() {
            continue;
        }
        std::fs::rename(detached.join(&name), detached.join(part))
            .with_context(|| format!("failed to rename {}", detached.join(&name).display()))?;
        restored += 1;
    }
    Ok(restored)
}

/// Before the server starts: the recorded tables still on the volume, and
/// for those the server will not finish, the part it was attaching renamed.
/// Runs after the flags of this start are written or called off.
pub fn prepare(data_dir: &Path) -> Result<Vec<Unfinished>> {
    let recorded = read(data_dir);
    if recorded.is_empty() {
        return Ok(Vec::new());
    }
    let mut unfinished = Vec::new();
    for pending in recorded {
        let dir = table_dir(data_dir, &pending.uuid);
        if !dir.is_dir() || !is_declared(data_dir, &pending.uuid) {
            continue;
        }
        let server_converts = dir.join(CONVERT_FLAG).exists();
        if !server_converts {
            let restored = restore_attaching(&dir)?;
            let left = detached_names(&dir).difference(&pending.kept).count();
            if left > 0 {
                warn!(
                    table = pending.uuid, parts = left, renamed = restored,
                    "a conversion was stopped halfway: parts are in detached/, attaching them once the server answers"
                );
            }
        }
        unfinished.push(Unfinished { pending, server_converts });
    }
    let still: Vec<Pending> = unfinished.iter().map(|u| u.pending.clone()).collect();
    write(data_dir, &still)?;
    Ok(unfinished)
}

pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn identifier(text: &str) -> String {
    format!("`{}`", text.replace('\\', "\\\\").replace('`', "\\`"))
}

/// The parts of a table's `detached/` listing the wrapper attaches: plain
/// names (no prefix the server gave them) that were not there before.
pub fn to_attach(detached: &[(String, String)], kept: &BTreeSet<String>) -> Vec<String> {
    detached
        .iter()
        .filter(|(name, reason)| reason.is_empty() && is_part_name(name) && !kept.contains(name))
        .map(|(name, _)| name.clone())
        .collect()
}

/// Parts the conversion still owes the table: the plain ones, and the one
/// the server is attaching right now.
fn owed(detached: &[(String, String)], kept: &BTreeSet<String>) -> usize {
    detached
        .iter()
        .filter(|(name, reason)| {
            reason == "attaching" || (reason.is_empty() && is_part_name(name) && !kept.contains(name))
        })
        .count()
}

/// What the server itself set aside (`broken_`, `unexpected_`, ...) since the
/// conversion began. Not attached: the wrapper cannot tell whether the rows
/// are in the table already.
fn set_aside<'a>(detached: &'a [(String, String)], kept: &BTreeSet<String>) -> Vec<&'a str> {
    detached
        .iter()
        .filter(|(name, reason)| !reason.is_empty() && reason != "attaching" && !kept.contains(name))
        .map(|(name, _)| name.as_str())
        .collect()
}

enum Step {
    Done,
    Waiting,
}

pub struct Finisher {
    client: Client,
    data_dir: PathBuf,
    tables: Vec<Unfinished>,
    /// Shared with the health server: true while a table is unfinished.
    unfinished: Arc<AtomicBool>,
}

impl Finisher {
    pub fn new(client: Client, data_dir: &Path, tables: Vec<Unfinished>, unfinished: Arc<AtomicBool>) -> Self {
        Self { client, data_dir: data_dir.to_path_buf(), tables, unfinished }
    }

    async fn name_of(&self, uuid: &str) -> Result<Option<(String, String)>> {
        let body = self
            .client
            .query(&format!(
                "SELECT database, name FROM system.tables WHERE uuid = {} FORMAT TSVRaw",
                literal(uuid)
            ))
            .await?;
        Ok(body.lines().next().and_then(|line| {
            let (database, table) = line.split_once('\t')?;
            Some((database.to_string(), table.to_string()))
        }))
    }

    async fn detached(&self, database: &str, table: &str) -> Result<Vec<(String, String)>> {
        let body = self
            .client
            .query(&format!(
                "SELECT name, reason FROM system.detached_parts WHERE database = {} AND table = {} FORMAT TSVRaw",
                literal(database),
                literal(table)
            ))
            .await?;
        Ok(body
            .lines()
            .filter_map(|line| {
                let (name, reason) = line.split_once('\t')?;
                Some((name.to_string(), reason.to_string()))
            })
            .collect())
    }

    /// `None` for a table that is not replicated.
    async fn is_readonly(&self, database: &str, table: &str) -> Result<Option<bool>> {
        let body = self
            .client
            .query(&format!(
                "SELECT is_readonly FROM system.replicas WHERE database = {} AND table = {} FORMAT TSVRaw",
                literal(database),
                literal(table)
            ))
            .await?;
        Ok(body.lines().next().map(|line| line.trim() == "1"))
    }

    /// A restore the wrapper asked for outlives the request that asked.
    async fn restore_is_running(&self) -> Result<bool> {
        let body = self
            .client
            .query("SELECT count() FROM system.processes WHERE query ILIKE 'SYSTEM RESTORE REPLICA%' FORMAT TSVRaw")
            .await?;
        Ok(body.trim() != "0")
    }

    async fn step(&self, table: &Unfinished) -> Result<Step> {
        let uuid = &table.pending.uuid;
        let dir = table_dir(&self.data_dir, uuid);
        if dir.join(CONVERT_FLAG).exists() {
            // Not started yet, or the server keeps the flag because it could
            // not reach Keeper: its own to retry at the next start.
            return Ok(Step::Waiting);
        }
        let Some((database, name)) = self.name_of(uuid).await? else {
            return Ok(if is_declared(&self.data_dir, uuid) { Step::Waiting } else { Step::Done });
        };
        let readonly = self.is_readonly(&database, &name).await?;
        let detached = self.detached(&database, &name).await?;
        if readonly != Some(true) && owed(&detached, &table.pending.kept) == 0 {
            let aside = set_aside(&detached, &table.pending.kept);
            if !aside.is_empty() {
                error!(
                    database, table = name, parts = aside.len(), first = aside[0],
                    "the server set parts aside in detached/ during the conversion: the table may miss their rows"
                );
            }
            return Ok(Step::Done);
        }
        if table.server_converts || self.restore_is_running().await? {
            // The server is attaching the parts itself.
            return Ok(Step::Waiting);
        }

        let full_name = format!("{}.{}", identifier(&database), identifier(&name));
        if readonly == Some(true) {
            // Stopped before the table reached Keeper. Refused, harmlessly,
            // for a table that is read-only for any other reason.
            match self.client.query(&format!("SYSTEM RESTORE REPLICA {full_name}")).await {
                Ok(_) => info!(database, table = name, "registered the table in Keeper"),
                Err(e) => warn!(database, table = name, error = %format!("{e:#}"), "table is read-only and could not be registered in Keeper yet"),
            }
            return Ok(Step::Waiting);
        }

        let parts = to_attach(&detached, &table.pending.kept);
        info!(database, table = name, parts = parts.len(), "attaching the parts a stopped conversion left in detached/");
        let mut failed = 0;
        for part in &parts {
            if let Err(e) = self
                .client
                .query(&format!("ALTER TABLE {full_name} ATTACH PART {}", literal(part)))
                .await
            {
                failed += 1;
                error!(database, table = name, part, error = %format!("{e:#}"), "could not attach a part");
            }
        }
        if failed == 0 {
            info!(database, table = name, parts = parts.len(), "the table has all its parts again");
        }
        // Checked again on the next pass, from what the server reports.
        Ok(Step::Waiting)
    }

    /// Run until every recorded table is whole.
    pub async fn run(mut self) {
        let mut passes = 0u64;
        while !self.tables.is_empty() {
            let mut left = Vec::new();
            let before = self.tables.len();
            for table in std::mem::take(&mut self.tables) {
                match self.step(&table).await {
                    Ok(Step::Done) => {
                        info!(table = table.pending.uuid, "table conversion is complete");
                    }
                    Ok(Step::Waiting) => left.push(table),
                    Err(e) => {
                        // The server takes a moment to answer after it starts.
                        if passes == 30 || (passes > 0 && passes.is_multiple_of(150)) {
                            error!(table = table.pending.uuid, error = %format!("{e:#}"), "cannot check a table conversion");
                        }
                        left.push(table);
                    }
                }
            }
            if left.len() != before {
                let still: Vec<Pending> = left.iter().map(|u| u.pending.clone()).collect();
                if let Err(e) = write(&self.data_dir, &still) {
                    error!(error = %format!("{e:#}"), "cannot update the record of table conversions");
                }
            }
            self.tables = left;
            passes += 1;
            if !self.tables.is_empty() {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
        self.unfinished.store(false, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_a_merge_or_a_mutation_replaced_are_outdated() {
        let listing = names(&[
            "all_1_1_0", "all_1_1_0_4", // mutated
            "all_2_2_0", "all_3_3_0", "all_2_3_1", // merged
            "all_5_5_0", // current
            "202401_1_1_0", "202402_1_1_0_7", // other partitions: nothing covers them
            "detached", "tmp_merge_all_1_9_2", "format_version.txt",
        ]);
        assert_eq!(outdated_parts(&listing), names(&["all_1_1_0", "all_2_2_0", "all_3_3_0"]));
    }

    #[test]
    fn an_outdated_part_left_in_detached_is_not_owed_under_either_name() {
        let dir = tempfile::tempdir().unwrap();
        for part in ["all_1_1_0", "all_1_1_0_4", "all_2_2_0", "detached/mine"] {
            std::fs::create_dir_all(dir.path().join(part)).unwrap();
        }
        let kept = not_owed(dir.path());
        assert_eq!(kept, names(&["all_1_1_0", "ignored_all_1_1_0", "mine"]));

        // Before 26: its own name. Since: the server's prefix. Neither waits.
        let before_26 = vec![("all_1_1_0".to_string(), String::new())];
        let since_26 = vec![("ignored_all_1_1_0".to_string(), "ignored".to_string())];
        assert_eq!(owed(&before_26, &kept), 0);
        assert!(to_attach(&before_26, &kept).is_empty());
        assert!(set_aside(&since_26, &kept).is_empty());
        // A current part the server did not attach is still owed.
        let stopped = vec![("all_2_2_0".to_string(), String::new())];
        assert_eq!(owed(&stopped, &kept), 1);
    }

    const UUID: &str = "3882fe35-3115-4cc7-abff-826077fd6958";

    fn names(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    fn volume() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().to_path_buf();
        std::fs::create_dir_all(data.join("metadata/app")).unwrap();
        std::fs::write(
            data.join("metadata/app/events.sql"),
            format!("ATTACH TABLE _ UUID '{UUID}'\n(\n    `id` UInt64\n)\nENGINE = MergeTree\nORDER BY id\n"),
        )
        .unwrap();
        std::fs::create_dir_all(table_dir(&data, UUID).join("detached")).unwrap();
        (dir, data)
    }

    #[test]
    fn the_record_round_trips_and_skips_what_is_not_a_uuid() {
        let pending = vec![
            Pending { uuid: UUID.into(), kept: names(&["all_1_1_0", "broken_all_2_2_0"]) },
            Pending { uuid: UUID.replace('3', "4"), kept: names(&[]) },
        ];
        assert_eq!(parse(&render(&pending)), pending);
        assert_eq!(parse("not-a-uuid\tx\n\n"), Vec::new());
    }

    #[test]
    fn a_table_is_recorded_once_with_what_was_already_detached() {
        let (_dir, data) = volume();
        std::fs::create_dir_all(table_dir(&data, UUID).join("detached/all_9_9_0")).unwrap();
        note(&data, UUID).unwrap();
        std::fs::create_dir_all(table_dir(&data, UUID).join("detached/all_1_1_0")).unwrap();
        note(&data, UUID).unwrap();
        assert_eq!(read(&data), vec![Pending { uuid: UUID.into(), kept: names(&["all_9_9_0"]) }]);
    }

    #[test]
    fn a_flagged_table_is_left_to_the_server() {
        let (_dir, data) = volume();
        note(&data, UUID).unwrap();
        let dir = table_dir(&data, UUID);
        std::fs::write(dir.join(CONVERT_FLAG), b"").unwrap();
        std::fs::create_dir_all(dir.join("detached/attaching_all_1_1_0")).unwrap();

        let unfinished = prepare(&data).unwrap();
        assert_eq!(unfinished.len(), 1);
        assert!(unfinished[0].server_converts);
        assert!(dir.join("detached/attaching_all_1_1_0").exists());
    }

    #[test]
    fn a_stopped_conversion_gets_its_attaching_part_back() {
        let (_dir, data) = volume();
        note(&data, UUID).unwrap();
        let dir = table_dir(&data, UUID);
        std::fs::create_dir_all(dir.join("detached/attaching_all_1_1_0")).unwrap();
        std::fs::create_dir_all(dir.join("detached/all_2_2_0")).unwrap();
        // A part of that name is already attached: the leftover stays.
        std::fs::create_dir_all(dir.join("detached/attaching_all_3_3_0")).unwrap();
        std::fs::create_dir_all(dir.join("all_3_3_0")).unwrap();

        let unfinished = prepare(&data).unwrap();
        assert_eq!(unfinished.len(), 1);
        assert!(!unfinished[0].server_converts);
        assert!(dir.join("detached/all_1_1_0").exists());
        assert!(!dir.join("detached/attaching_all_1_1_0").exists());
        assert!(dir.join("detached/attaching_all_3_3_0").exists());
    }

    #[test]
    fn a_dropped_table_leaves_the_record() {
        let (_dir, data) = volume();
        note(&data, UUID).unwrap();
        std::fs::remove_file(data.join("metadata/app/events.sql")).unwrap();
        assert_eq!(prepare(&data).unwrap(), Vec::new());
        assert!(!data.join(PENDING_FILE).exists());
    }

    #[test]
    fn only_the_conversions_own_plain_parts_are_attached() {
        let detached = vec![
            ("all_1_1_0".to_string(), String::new()),
            ("all_2_2_0".to_string(), String::new()),
            ("ignored_all_3_3_0".to_string(), "ignored".to_string()),
            ("attaching_all_4_4_0".to_string(), "attaching".to_string()),
            ("it's".to_string(), String::new()),
        ];
        let kept = names(&["all_2_2_0"]);
        assert_eq!(to_attach(&detached, &kept), vec!["all_1_1_0".to_string()]);
        // The part being attached still counts as owed; the user's does not.
        assert_eq!(owed(&detached, &kept), 2);
        assert_eq!(owed(&detached[1..3], &kept), 0);
        assert_eq!(set_aside(&detached, &kept), vec!["ignored_all_3_3_0"]);
    }

    #[test]
    fn names_are_quoted_for_a_query() {
        assert_eq!(literal("it's"), r"'it\'s'");
        assert_eq!(identifier("my`db"), r"`my\`db`");
    }
}
