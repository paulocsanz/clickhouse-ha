//! Backups to a bucket, and a restore from one.
//!
//! **Where.** The bucket is declared to the server as an `s3_plain` disk in a
//! drop-in of its own, so the credentials stay in a file only the server
//! reads: a `BACKUP ... TO S3(url, key, secret)` would put the key in
//! `system.backups` and in the query log. The disk skips the access check at
//! startup; with it, a wrong credential or a missing bucket stops the
//! database from booting.
//!
//! **What.** Every database but the server's own, and from `system` only the
//! tables that hold what the user created: users, roles, grants, profiles,
//! quotas, row policies and SQL functions. The rest of `system` depends on
//! the server it was read on (a replica has tables about Keeper that a
//! standalone server cannot create) or is the server's own log, which a
//! restore refuses because the table already has rows.
//!
//! **When.** A full backup every `CLICKHOUSE_BACKUP_FULL_EVERY` (a day), and
//! between two of them an incremental every
//! `CLICKHOUSE_BACKUP_INCREMENTAL_EVERY` (an hour). A full backup and its
//! incrementals share a folder:
//!
//! ```text
//! <path>/20261207T233000Z/full
//! <path>/20261207T233000Z/incr-20261208T003000Z
//! ```
//!
//! Every incremental is taken on top of the full backup of its folder, not
//! of the incremental before it: it holds what changed since the full. A
//! restore then reads two backups whatever the hour, and one incremental
//! lost or broken costs only itself. The price is that the incrementals of a
//! folder grow until the next full.
//!
//! The schedule is kept in a file on the volume, so a restart does not take
//! a backup early and a new volume starts with a full one. So does a bucket
//! or a folder the service was not backing up to before. A backup that
//! fails is tried again under a new name; what it left in the bucket has no
//! `.backup` file and is not a backup.
//!
//! **How long.** A restore can go back `CLICKHOUSE_BACKUP_RETENTION` (a
//! week). After a backup, the folders older than the newest full backup that
//! is at least that old are removed: that one is what a restore to the far
//! end of the week reads, so it stays, with its incrementals. The newest full
//! backup is never removed, whatever the clock says. A folder leaves the list
//! of backups first, then loses the manifest of its full backup, and only then
//! its files: cut short at any point, what is left is not a backup and goes
//! with the next one.
//!
//! **In a cluster** every replica holds all the data, so one backs up for
//! all: the first one (config.rs), and only while it is not behind the
//! others.
//!
//! **Restore.** With `CLICKHOUSE_RESTORE_FROM_*` and either
//! `CLICKHOUSE_RESTORE_BACKUP=<folder>/<backup>` or
//! `CLICKHOUSE_RECOVERY_TARGET_TIME=<moment>`, a standalone service restores
//! a backup before it starts for good, and a marker on the volume keeps it
//! from doing so again. With a moment, the backup is the newest complete one
//! that started at or before it: the bucket is listed with `clickhouse-disks`,
//! which reads the disk the server was given and needs no server running. It is meant for a new service with an empty
//! volume: ClickHouse refuses to restore over a table that holds rows.
//!
//! The restore runs in a server of its own, started with a Keeper inside it
//! and stopped when the restore ends. A backup taken on a replica holds
//! `Replicated*` tables, which a server without Keeper cannot create. With
//! the temporary Keeper they come back as they were, with their rows; the
//! wrapper then gives them their plain engines back in the metadata
//! (replication.rs, the same step that takes a cluster back to one service)
//! and removes the Keeper. A backup of a standalone server goes through the
//! same steps and nothing is converted.
//!
//! `/health` answers for the server of the restore as it does for the real
//! one: a restore takes as long as the data is large, and a deployment that
//! fails its health check is stopped. An interrupted restore is not resumed.
//!
//! The base of an incremental is named in the query: the incremental records
//! it under the source's disk name, which the restoring server does not have.

use crate::client::Client;
use crate::config::{BackupConfig, Config, RestoreConfig, RestoreTarget, S3Location};
use crate::health_server::AppState;
use crate::keeper::{CLIENT_PORT, RAFT_PORT};
use crate::process_manager;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::signal::unix::{signal, SignalKind};
use tracing::{error, info, warn};

pub const DROP_IN_NAME: &str = "railway-backup.xml";
pub const PASS_DROP_IN_NAME: &str = "railway-restore-pass.xml";
pub const BACKUP_DISK: &str = "railway_backups";
pub const RESTORE_DISK: &str = "railway_restore";
const STATE_FILE: &str = ".railway-backup.json";
const RESTORE_MARKER: &str = ".railway-restore.json";
/// Where the Keeper of a restore keeps its files, on the volume.
const PASS_KEEPER_DIR: &str = "railway-restore-keeper";
const FULL: &str = "full";
/// The object that makes a folder in the bucket a backup: written last.
const MANIFEST: &str = ".backup";
/// The longest the bucket may take to list a folder, or to read or write
/// the list of backups.
const BUCKET_TIMEOUT: Duration = Duration::from_secs(120);
/// The longest the bucket may take to remove a folder of backups: one object
/// at a time for the files of a full backup and of its incrementals.
const REMOVE_TIMEOUT: Duration = Duration::from_secs(1800);
const INCREMENTAL_PREFIX: &str = "incr-";
/// The object, next to the backups, that lists the complete ones.
const INDEX: &str = "backups.json";
const SERVER_DATABASES: &[&str] = &["system", "information_schema", "INFORMATION_SCHEMA"];
/// The tables of `system` that hold what the user created.
const ACCESS_TABLES: &[&str] = &[
    "users",
    "roles",
    "settings_profiles",
    "row_policies",
    "quotas",
    "functions",
];
/// A service asked to restore never starts without what it was asked for:
/// started empty, it would pass for the restored database.
const REFUSED: &str = "the restore this service was asked for did not happen: it does not start";
/// How often a running backup or restore is looked at.
const POLL: Duration = Duration::from_secs(2);
/// The longest the scheduler sleeps before it looks at the clock again.
const MAX_SLEEP: u64 = 60;
/// Wait after a failed backup, unless the schedule is tighter than that.
const RETRY_AFTER: u64 = 300;

/// The disks drop-in, or `None` when neither backup nor restore is set.
pub fn render_disks(backup: Option<&S3Location>, restore: Option<&S3Location>) -> Option<String> {
    let disks: Vec<(&str, &S3Location)> = [(BACKUP_DISK, backup), (RESTORE_DISK, restore)]
        .into_iter()
        .filter_map(|(name, location)| location.map(|l| (name, l)))
        .collect();
    if disks.is_empty() {
        return None;
    }
    let mut xml = String::from("<clickhouse>\n    <storage_configuration>\n        <disks>\n");
    for (name, location) in &disks {
        xml.push_str(&format!(
            "            <{name}>\n\
             \x20               <type>s3_plain</type>\n\
             \x20               <endpoint>{}</endpoint>\n\
             \x20               <access_key_id>{}</access_key_id>\n\
             \x20               <secret_access_key>{}</secret_access_key>\n\
             \x20               <skip_access_check>true</skip_access_check>\n\
             \x20           </{name}>\n",
            escape(&location.url()),
            escape(&location.key),
            escape(&location.secret),
        ));
    }
    xml.push_str("        </disks>\n    </storage_configuration>\n    <backups>\n");
    for (name, _) in &disks {
        xml.push_str(&format!("        <allowed_disk>{name}</allowed_disk>\n"));
    }
    xml.push_str("    </backups>\n</clickhouse>\n");
    Some(xml)
}

/// The drop-in of a restore: a one-node Keeper inside the server, and the
/// server pointed at it.
pub fn render_pass(keeper_dir: &Path) -> String {
    format!(
        "<clickhouse>\n\
         \x20   <keeper_server>\n\
         \x20       <tcp_port>{CLIENT_PORT}</tcp_port>\n\
         \x20       <server_id>1</server_id>\n\
         \x20       <log_storage_path>{logs}</log_storage_path>\n\
         \x20       <snapshot_storage_path>{snapshots}</snapshot_storage_path>\n\
         \x20       <raft_configuration>\n\
         \x20           <server><id>1</id><hostname>localhost</hostname><port>{RAFT_PORT}</port></server>\n\
         \x20       </raft_configuration>\n\
         \x20   </keeper_server>\n\
         \x20   <zookeeper>\n\
         \x20       <node><host>localhost</host><port>{CLIENT_PORT}</port></node>\n\
         \x20   </zookeeper>\n\
         \x20   <macros>\n\
         \x20       <shard>1</shard>\n\
         \x20       <replica>restore</replica>\n\
         \x20   </macros>\n\
         </clickhouse>\n",
        logs = escape(&keeper_dir.join("logs").to_string_lossy()),
        snapshots = escape(&keeper_dir.join("snapshots").to_string_lossy()),
    )
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Write the disks drop-in before the server starts.
pub fn write_disks(config: &Config) -> Result<()> {
    let backup = config.backup.as_ref().map(|b| &b.location);
    let restore = config.restore.as_ref().map(|r| &r.location);
    match render_disks(backup, restore) {
        Some(xml) => crate::server_config::write_drop_in(&config.config_d, DROP_IN_NAME, &xml),
        None => Ok(()),
    }
}

/// What the scheduler remembers between backups, kept on the volume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    /// Where the chain is, as the disk's endpoint. A schedule kept for
    /// another bucket or folder is not this one's: the next backup there is
    /// a full one.
    #[serde(default)]
    pub target: String,
    /// Folder of the current full backup and its incrementals.
    pub chain: String,
    /// Unix time the full backup of the chain started.
    pub full_at: u64,
    /// Unix time the newest backup of the chain started.
    pub last_at: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Due {
    Full,
    Incremental,
    /// Nothing for this many seconds.
    Wait(u64),
}

pub fn due(state: Option<&State>, now: u64, config: &BackupConfig) -> Due {
    let Some(state) = state else {
        return Due::Full;
    };
    let full_in = (state.full_at + config.full_every).saturating_sub(now);
    if full_in == 0 {
        return Due::Full;
    }
    let Some(every) = config.incremental_every else {
        return Due::Wait(full_in);
    };
    match (state.last_at + every).saturating_sub(now) {
        0 => Due::Incremental,
        incremental_in => Due::Wait(full_in.min(incremental_in)),
    }
}

/// `20261207T233000Z` for a Unix time: sorts by time, safe in a key.
pub fn stamp(unix: u64) -> String {
    let (days, secs) = (unix / 86400, unix % 86400);
    // Days since 1970-01-01 to a civil date (Howard Hinnant's algorithm).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60
    )
}

fn disk(name: &str, backup: &str) -> String {
    format!("Disk('{name}', '{backup}')")
}

/// A database name as an identifier in a query.
fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// The full backup an incremental was taken on top of; `None` for a backup
/// that is not named as an incremental.
pub fn base_of(backup: &str) -> Option<String> {
    let (chain, name) = backup.rsplit_once('/')?;
    name.starts_with(INCREMENTAL_PREFIX)
        .then(|| format!("{chain}/{FULL}"))
}

/// `databases` are the user's; the tables of `system` that hold what the
/// user created are always added.
pub fn backup_statement(databases: &[String], backup: &str, base: Option<&str>) -> String {
    let elements: Vec<String> = databases
        .iter()
        .map(|database| format!("DATABASE {}", quoted(database)))
        .chain(
            ACCESS_TABLES
                .iter()
                .map(|table| format!("TABLE system.{table}")),
        )
        .collect();
    let mut sql = format!(
        "BACKUP {} TO {} SETTINGS async = 1",
        elements.join(", "),
        disk(BACKUP_DISK, backup)
    );
    if let Some(base) = base {
        sql.push_str(&format!(", base_backup = {}", disk(BACKUP_DISK, base)));
    }
    sql
}

/// A new service already has `default` and the database of `CLICKHOUSE_DB`
/// as plain databases; in a backup taken on a replica they are replicated
/// ones. The tables are restored into the databases that are there.
pub fn restore_statement(backup: &str) -> String {
    let mut sql = format!(
        "RESTORE ALL FROM {} SETTINGS async = 1, allow_different_database_def = 1",
        disk(RESTORE_DISK, backup)
    );
    if let Some(base) = base_of(backup) {
        sql.push_str(&format!(", base_backup = {}", disk(RESTORE_DISK, &base)));
    }
    sql
}

/// A row of `system.backups` for one operation.
#[derive(Debug, Deserialize)]
struct Progress {
    status: String,
    error: String,
    files: String,
    bytes: String,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Option<T> {
    serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(value)?)
        .with_context(|| format!("failed to write {}", tmp.display()))?;
    std::fs::rename(&tmp, path).with_context(|| format!("failed to write {}", path.display()))
}

/// Start one backup or restore and wait for it to end.
async fn run(client: &Client, statement: &str, done: &str) -> Result<Progress> {
    let started = client.query(&format!("{statement} FORMAT TSV")).await?;
    let id = started.split('\t').next().unwrap_or_default().trim();
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
        bail!("the server gave no operation id");
    }
    loop {
        tokio::time::sleep(POLL).await;
        let row = client
            .query(&format!(
                "SELECT toString(status) AS status, error, toString(num_files) AS files, \
                 toString(total_size) AS bytes FROM system.backups WHERE id = '{id}' \
                 FORMAT JSONEachRow"
            ))
            .await?;
        let Some(line) = row.lines().next() else {
            bail!("the server forgot the operation: it restarted before the end");
        };
        let progress: Progress =
            serde_json::from_str(line).context("unreadable row in system.backups")?;
        if progress.status == done {
            return Ok(progress);
        }
        if progress.status.ends_with("_FAILED") || progress.status.ends_with("_CANCELLED") {
            bail!(
                "{}",
                progress.error.lines().next().unwrap_or(&progress.status)
            );
        }
    }
}

/// Whether a name is a moment the way backups are named: `20261207T233000Z`.
fn is_stamp(name: &str) -> bool {
    name.len() == 16
        && name.bytes().enumerate().all(|(i, b)| match i {
            8 => b == b'T',
            15 => b == b'Z',
            _ => b.is_ascii_digit(),
        })
}

/// A bucket, as one of the disks the server was given.
trait Bucket {
    /// The names in a folder.
    async fn list(&self, folder: &str) -> Result<Vec<String>>;
    async fn read(&self, object: &str) -> Result<String>;
    async fn write(&self, object: &str, contents: &str) -> Result<()>;
    /// Remove an object, or a folder with all that is in it.
    async fn remove(&self, path: &str, folder: bool) -> Result<()>;
}

/// A disk of the server, reached with `clickhouse-disks`: it reads the
/// server's configuration and needs no server running, nor disturbs one.
struct Disk {
    server_config: PathBuf,
    name: &'static str,
}

impl Disk {
    fn new(config: &Config, name: &'static str) -> Self {
        Self {
            server_config: config.config_d.with_file_name("config.xml"),
            name,
        }
    }

    async fn run(&self, query: &str, input: Option<&str>, timeout: Duration) -> Result<String> {
        let mut child = tokio::process::Command::new("clickhouse-disks")
            .arg("--config-file")
            .arg(&self.server_config)
            .args(["--disk", self.name, "--query", query])
            .current_dir("/tmp")
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("failed to run clickhouse-disks")?;
        if let (Some(input), Some(mut stdin)) = (input, child.stdin.take()) {
            stdin
                .write_all(input.as_bytes())
                .await
                .context("failed to hand clickhouse-disks its input")?;
        }
        let output = tokio::time::timeout(timeout, child.wait_with_output())
            .await
            .context("the bucket took too long to answer")?
            .context("failed to run clickhouse-disks")?;
        // It reports some failures with a zero exit status.
        let complaint = String::from_utf8_lossy(&output.stderr);
        if let Some(line) = complaint.lines().find(|line| !line.trim().is_empty()) {
            bail!("the bucket refused `{query}`: {}", line.trim());
        }
        if !output.status.success() {
            bail!("the bucket refused `{query}`: {}", output.status);
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

impl Bucket for Disk {
    async fn list(&self, folder: &str) -> Result<Vec<String>> {
        let folder = if folder.is_empty() { "." } else { folder };
        Ok(self
            .run(&format!("ls --all {folder}"), None, BUCKET_TIMEOUT)
            .await?
            .lines()
            .map(|line| line.trim().to_string())
            .filter(|line| !line.is_empty())
            .collect())
    }

    async fn read(&self, object: &str) -> Result<String> {
        self.run(&format!("read {object}"), None, BUCKET_TIMEOUT)
            .await
    }

    async fn write(&self, object: &str, contents: &str) -> Result<()> {
        self.run(&format!("write {object}"), Some(contents), BUCKET_TIMEOUT)
            .await?;
        Ok(())
    }

    async fn remove(&self, path: &str, folder: bool) -> Result<()> {
        let query = if folder {
            format!("remove --recursive {path}")
        } else {
            format!("remove {path}")
        };
        self.run(&query, None, REMOVE_TIMEOUT).await?;
        Ok(())
    }
}

/// The newest complete backup that started at or before `stamp`; `None` when
/// the bucket has none that old. An incremental counts only with the full of
/// its folder, which a restore reads first.
async fn newest_at(bucket: &impl Bucket, stamp: &str) -> Result<Option<String>> {
    let at_or_before = |names: Vec<String>, prefix: &str| {
        let mut names: Vec<String> = names
            .into_iter()
            .filter(|name| {
                name.strip_prefix(prefix)
                    .is_some_and(|taken| is_stamp(taken) && taken <= stamp)
            })
            .collect();
        names.sort();
        names.reverse();
        names
    };
    for chain in at_or_before(bucket.list("").await?, "") {
        let complete = |names: Vec<String>| names.iter().any(|name| name == MANIFEST);
        if !complete(bucket.list(&format!("{chain}/{FULL}")).await?) {
            continue;
        }
        for incremental in at_or_before(bucket.list(&chain).await?, INCREMENTAL_PREFIX) {
            let backup = format!("{chain}/{incremental}");
            if complete(bucket.list(&backup).await?) {
                return Ok(Some(backup));
            }
        }
        return Ok(Some(format!("{chain}/{FULL}")));
    }
    Ok(None)
}

/// The complete backups of a bucket, oldest first, kept in the bucket next
/// to them: what tells the moments a restore can reach without a server to
/// ask, nor a listing of every folder.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Index {
    backups: Vec<Indexed>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Indexed {
    /// `<folder>/<backup>`, as a restore names it.
    name: String,
    /// When it started. A restore to this moment or a later one can use it.
    #[serde(rename = "takenAt")]
    taken_at: String,
}

/// `2026-12-07T23:30:00Z` for the stamp `20261207T233000Z`.
fn rfc3339(stamp: &str) -> String {
    format!(
        "{}-{}-{}T{}:{}:{}Z",
        &stamp[..4],
        &stamp[4..6],
        &stamp[6..8],
        &stamp[9..11],
        &stamp[11..13],
        &stamp[13..15]
    )
}

/// The index as the bucket should have it now. Only the newest folder `known`
/// names, and the ones after it, are looked into: an older folder gets no new
/// backup, and what was complete there stays so while the folder exists.
async fn indexed(bucket: &impl Bucket, root: &[String], known: &Index) -> Result<Index> {
    let mut chains: Vec<&String> = root.iter().filter(|name| is_stamp(name)).collect();
    chains.sort();
    let chain_of = |name: &str| name.split('/').next().unwrap_or_default().to_string();
    let newest_known = known.backups.last().map(|backup| chain_of(&backup.name));
    let settled = |chain: &str| newest_known.as_deref().is_some_and(|newest| chain < newest);
    let mut backups: Vec<Indexed> = known
        .backups
        .iter()
        .filter(|backup| {
            let chain = chain_of(&backup.name);
            settled(&chain) && chains.iter().any(|existing| **existing == chain)
        })
        .cloned()
        .collect();
    for chain in chains.into_iter().filter(|chain| !settled(chain)) {
        let mut incrementals: Vec<String> = bucket
            .list(chain)
            .await?
            .into_iter()
            .filter(|name| name.strip_prefix(INCREMENTAL_PREFIX).is_some_and(is_stamp))
            .collect();
        incrementals.sort();
        let taken = std::iter::once((FULL.to_string(), chain.clone())).chain(
            incrementals
                .into_iter()
                .map(|name| (name.clone(), name[INCREMENTAL_PREFIX.len()..].to_string())),
        );
        for (backup, stamp) in taken {
            let name = format!("{chain}/{backup}");
            let complete = known.backups.iter().any(|known| known.name == name)
                || bucket
                    .list(&name)
                    .await?
                    .iter()
                    .any(|file| file == MANIFEST);
            if complete {
                backups.push(Indexed {
                    name,
                    taken_at: rfc3339(&stamp),
                });
            } else if backup == FULL {
                // Its incrementals are of no use without it.
                break;
            }
        }
    }
    Ok(Index { backups })
}

/// The folders a restore no longer needs, oldest first: the ones older than
/// the newest full backup taken at or before `cutoff`. A restore to `cutoff`
/// or to any later moment reads that full backup or a later one. With no
/// full backup that old, nothing is: the newest one always stays.
fn expired(root: &[String], index: &Index, cutoff: &str) -> Vec<String> {
    let kept_from = index
        .backups
        .iter()
        .filter_map(|backup| backup.name.strip_suffix(&format!("/{FULL}")))
        .filter(|chain| *chain <= cutoff)
        .max();
    let Some(kept_from) = kept_from else {
        return Vec::new();
    };
    let mut folders: Vec<String> = root
        .iter()
        .filter(|name| is_stamp(name) && name.as_str() < kept_from)
        .cloned()
        .collect();
    folders.sort();
    folders
}

/// Bring the index of the bucket up to date, without the backups older than
/// `cutoff` when there is one. The number of backups in it, and the folders
/// that are now to be removed.
async fn write_index(bucket: &impl Bucket, cutoff: Option<&str>) -> Result<(usize, Vec<String>)> {
    let root = bucket.list("").await?;
    let known = if root.iter().any(|name| name == INDEX) {
        // One that cannot be read is built again from the bucket.
        serde_json::from_str(&bucket.read(INDEX).await?).ok()
    } else {
        None
    };
    let mut index = indexed(bucket, &root, known.as_ref().unwrap_or(&Index::default())).await?;
    let old = cutoff
        .map(|cutoff| expired(&root, &index, cutoff))
        .unwrap_or_default();
    index.backups.retain(|backup| {
        let chain = backup.name.split('/').next().unwrap_or_default();
        !old.iter().any(|folder| folder == chain)
    });
    if known.as_ref() != Some(&index) {
        let contents = serde_json::to_string(&index).context("failed to encode the index")?;
        bucket.write(INDEX, &contents).await?;
    }
    Ok((index.backups.len(), old))
}

/// Remove folders of backups the index no longer names. The manifest of the
/// full backup goes first: without it nothing in the folder is a backup,
/// however far the removal gets.
async fn remove_folders(bucket: &impl Bucket, folders: &[String]) -> Result<()> {
    for folder in folders {
        let full = format!("{folder}/{FULL}");
        if bucket.list(&full).await?.iter().any(|name| name == MANIFEST) {
            bucket.remove(&format!("{full}/{MANIFEST}"), false).await?;
        }
        bucket.remove(folder, true).await?;
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct Restored {
    /// What the service was asked for: the name of a backup, or a moment.
    /// Absent from a marker written when only names could be asked for.
    #[serde(default)]
    asked: String,
    backup: String,
    finished_at: u64,
}

impl Restored {
    fn asked(&self) -> &str {
        if self.asked.is_empty() {
            &self.backup
        } else {
            &self.asked
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RestoreState {
    NotAsked,
    /// Asked for, and this volume has not been restored yet.
    Pending,
    Done,
    /// The volume was restored for another name or moment: this backup.
    Other(String),
}

pub fn restore_state(data_dir: &Path, restore: Option<&RestoreConfig>) -> RestoreState {
    let Some(restore) = restore else {
        return RestoreState::NotAsked;
    };
    match read_json::<Restored>(&data_dir.join(RESTORE_MARKER)) {
        None => RestoreState::Pending,
        Some(done) if done.asked() == restore.target.asked() => RestoreState::Done,
        Some(done) => RestoreState::Other(done.backup),
    }
}

/// Run the restore this service was asked for, if it has not run on this
/// volume. Returns whether a restore server ran: its tables may be
/// replicated ones, which the caller makes standalone before the real start.
/// A restore that fails is logged and does not stop the service.
pub async fn restore_if_asked(config: &Config, args: &[String], health: &AppState) -> Result<bool> {
    let Some(restore) = &config.restore else {
        return Ok(false);
    };
    match restore_state(&config.data_dir, Some(restore)) {
        RestoreState::NotAsked => Ok(false),
        RestoreState::Done => {
            info!(asked = %restore.target.asked(), "restore: already done on this volume");
            Ok(false)
        }
        RestoreState::Other(done) => {
            warn!(
                restored = %done,
                asked = %restore.target.asked(),
                "restore: this volume was already restored from another backup; nothing is restored again"
            );
            Ok(false)
        }
        RestoreState::Pending => {
            restore_pass(config, restore, args, health).await?;
            Ok(true)
        }
    }
}

enum PassEnd {
    Restored(Result<Progress>),
    ServerStopped,
    Terminated,
}

async fn restore_pass(
    config: &Config,
    restore: &RestoreConfig,
    args: &[String],
    health: &AppState,
) -> Result<()> {
    let started = now();
    let backup = match &restore.target {
        RestoreTarget::Backup(name) => name.clone(),
        RestoreTarget::Time { asked, stamp } => {
            let disk = Disk::new(config, RESTORE_DISK);
            let found = newest_at(&disk, stamp).await.and_then(|found| {
                found.context("the bucket has no complete backup taken at or before that moment")
            });
            match found {
                Ok(backup) => backup,
                Err(e) => {
                    error!(target_time = %asked, error = %format!("{e:#}"), "restore: failed");
                    return Err(e.context(REFUSED));
                }
            }
        }
    };
    let backup = backup.as_str();

    let keeper_dir = config.data_dir.join(PASS_KEEPER_DIR);
    let drop_in = config.config_d.join(PASS_DROP_IN_NAME);
    // A restore that died halfway left its Keeper behind.
    let _ = std::fs::remove_dir_all(&keeper_dir);
    crate::server_config::write_drop_in(
        &config.config_d,
        PASS_DROP_IN_NAME,
        &render_pass(&keeper_dir),
    )?;

    match &restore.target {
        RestoreTarget::Backup(_) => info!(backup, "restore: started"),
        RestoreTarget::Time { asked, .. } => {
            info!(backup, target_time = %asked, "restore: started")
        }
    }
    let shutdown_timeout = Duration::from_secs(config.shutdown_timeout_secs);
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut child = process_manager::spawn_server(args, false)?;
    if let Some(pid) = child.id() {
        health.child_pid.store(pid as i32, Ordering::Relaxed);
    }
    let client = Client::new(
        config.http_port,
        &restore.credentials.user,
        &restore.credentials.password,
    );
    let statement = restore_statement(backup);
    let end = tokio::select! {
        _ = child.wait() => PassEnd::ServerStopped,
        _ = sigterm.recv() => PassEnd::Terminated,
        result = async {
            // The entrypoint's first-boot server answers too; the restore
            // waits for the one that stays.
            while health.ready().await.is_err() {
                tokio::time::sleep(POLL).await;
            }
            run(&client, &statement, "RESTORED").await
        } => PassEnd::Restored(result),
    };
    process_manager::stop(&mut child, shutdown_timeout).await;
    health.child_pid.store(0, Ordering::Relaxed);
    let _ = std::fs::remove_file(&drop_in);
    let _ = std::fs::remove_dir_all(&keeper_dir);

    let outcome = match end {
        PassEnd::Terminated => {
            info!("received SIGTERM during the restore, shutting down");
            std::process::exit(0);
        }
        PassEnd::ServerStopped => Err(anyhow::anyhow!(
            "the server stopped before the restore ended"
        )),
        PassEnd::Restored(result) => result,
    };
    match outcome {
        Ok(progress) => {
            write_json(
                &config.data_dir.join(RESTORE_MARKER),
                &Restored {
                    asked: restore.target.asked().to_string(),
                    backup: backup.to_string(),
                    finished_at: now(),
                },
            )?;
            info!(
                backup,
                files = %progress.files,
                bytes = %progress.bytes,
                seconds = now().saturating_sub(started),
                "restore: finished"
            );
        }
        Err(e) => {
            error!(backup, error = %format!("{e:#}"), "restore: failed");
            return Err(e.context(REFUSED));
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct Named {
    name: String,
}

pub struct Runner {
    client: Client,
    data_dir: PathBuf,
    backup: BackupConfig,
    disk: Disk,
    health: Arc<AppState>,
}

impl Runner {
    /// `None` when this service takes no backup: no bucket, or a restore it
    /// was asked for that did not happen (its backups would be of nothing).
    pub fn new(config: &Config, health: Arc<AppState>) -> Option<Self> {
        let backup = config.backup.clone()?;
        match restore_state(&config.data_dir, config.restore.as_ref()) {
            RestoreState::NotAsked | RestoreState::Done => {}
            RestoreState::Pending | RestoreState::Other(_) => return None,
        }
        Some(Self {
            client: Client::new(
                config.http_port,
                &backup.credentials.user,
                &backup.credentials.password,
            ),
            data_dir: config.data_dir.clone(),
            backup,
            disk: Disk::new(config, BACKUP_DISK),
            health,
        })
    }

    async fn databases(&self) -> Result<Vec<String>> {
        let excluded: Vec<String> = SERVER_DATABASES.iter().map(|d| format!("'{d}'")).collect();
        let rows = self
            .client
            .query(&format!(
                "SELECT name FROM system.databases WHERE name NOT IN ({}) ORDER BY name \
                 FORMAT JSONEachRow",
                excluded.join(", ")
            ))
            .await?;
        rows.lines()
            .map(|line| {
                serde_json::from_str::<Named>(line)
                    .map(|row| row.name)
                    .context("unreadable row in system.databases")
            })
            .collect()
    }

    /// Take a backup and record it: an incremental in `chain`, or a full
    /// backup that opens a new one.
    async fn back_up(&self, chain: Option<&State>) -> Result<State> {
        let started = now();
        let (next, name, kind) = match chain {
            Some(state) => (
                State {
                    last_at: started,
                    ..state.clone()
                },
                format!("{}/{INCREMENTAL_PREFIX}{}", state.chain, stamp(started)),
                "incremental",
            ),
            None => {
                let chain = stamp(started);
                let name = format!("{chain}/{FULL}");
                (
                    State {
                        target: self.backup.location.url(),
                        chain,
                        full_at: started,
                        last_at: started,
                    },
                    name,
                    "full",
                )
            }
        };
        info!(backup = %name, kind, "backup: started");
        let databases = self.databases().await?;
        let progress = run(
            &self.client,
            &backup_statement(&databases, &name, base_of(&name).as_deref()),
            "BACKUP_CREATED",
        )
        .await?;
        write_json(&self.data_dir.join(STATE_FILE), &next)?;
        info!(
            backup = %name,
            kind,
            files = %progress.files,
            bytes = %progress.bytes,
            seconds = now().saturating_sub(started),
            "backup: finished"
        );
        Ok(next)
    }

    /// List the complete backups in the bucket, for whoever asks which
    /// moments a restore can reach, and remove the ones too old to keep. A
    /// list that could not be written is written after the next backup, and
    /// a folder that could not be removed is removed then; the backups a
    /// restore can use are there either way.
    async fn index(&self) {
        let cutoff = self
            .backup
            .retention
            .map(|keep| stamp(now().saturating_sub(keep)));
        let old = match write_index(&self.disk, cutoff.as_deref()).await {
            Ok((backups, old)) => {
                info!(backups, object = %INDEX, "backup: listed");
                old
            }
            Err(e) => {
                warn!(error = %format!("{e:#}"), "backup: not listed");
                return;
            }
        };
        if old.is_empty() {
            return;
        }
        match remove_folders(&self.disk, &old).await {
            Ok(()) => info!(
                folders = old.len(),
                oldest = %old[0],
                newest = %old[old.len() - 1],
                "backup: expired"
            ),
            Err(e) => warn!(error = %format!("{e:#}"), "backup: not expired"),
        }
    }

    /// Run for the life of the container.
    pub async fn run_forever(self) {
        let retry_after = RETRY_AFTER
            .min(self.backup.full_every)
            .min(self.backup.incremental_every.unwrap_or(u64::MAX));
        let target = self.backup.location.url();
        let mut state = read_json::<State>(&self.data_dir.join(STATE_FILE))
            .filter(|state| state.target == target);
        // Once at the start too: the bucket may hold backups from before
        // this image listed them.
        let mut listed = false;
        loop {
            if !listed && self.health.ready().await.is_ok() {
                self.index().await;
                listed = true;
            }
            let chain = match due(state.as_ref(), now(), &self.backup) {
                Due::Wait(secs) => {
                    tokio::time::sleep(Duration::from_secs(secs.clamp(1, MAX_SLEEP))).await;
                    continue;
                }
                Due::Full => None,
                Due::Incremental => state.as_ref(),
            };
            // Not while the server is starting, and on a replica not while
            // it is behind the others: the backup would lack their rows.
            if self.health.ready().await.is_err() {
                tokio::time::sleep(POLL).await;
                continue;
            }
            match self.back_up(chain).await {
                Ok(next) => {
                    state = Some(next);
                    self.index().await;
                }
                Err(e) => {
                    error!(error = %format!("{e:#}"), "backup: failed");
                    tokio::time::sleep(Duration::from_secs(retry_after)).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Credentials;

    fn location(bucket: &str) -> S3Location {
        S3Location {
            endpoint: "https://t3.storageapi.dev".into(),
            bucket: bucket.into(),
            key: "key&id".into(),
            secret: "s<e>cret".into(),
            path: "clickhouse".into(),
        }
    }

    fn credentials() -> Credentials {
        Credentials {
            user: "default".into(),
            password: "pw".into(),
        }
    }

    fn config(full_every: u64, incremental_every: Option<u64>) -> BackupConfig {
        BackupConfig {
            location: location("b"),
            full_every,
            incremental_every,
            retention: None,
            credentials: credentials(),
        }
    }

    fn state(full_at: u64, last_at: u64) -> State {
        State {
            target: "https://t3.storageapi.dev/b/clickhouse/".into(),
            chain: "c".into(),
            full_at,
            last_at,
        }
    }

    #[test]
    fn no_bucket_writes_no_drop_in() {
        assert_eq!(render_disks(None, None), None);
    }

    #[test]
    fn each_bucket_is_a_plain_disk_that_backups_may_use() {
        let xml = render_disks(Some(&location("src")), Some(&location("dst"))).unwrap();
        assert!(xml.contains("<railway_backups>\n                <type>s3_plain</type>"));
        assert!(xml.contains("<endpoint>https://t3.storageapi.dev/src/clickhouse/</endpoint>"));
        assert!(xml.contains("<railway_restore>"));
        assert!(xml.contains("<endpoint>https://t3.storageapi.dev/dst/clickhouse/</endpoint>"));
        assert!(xml.contains("<access_key_id>key&amp;id</access_key_id>"));
        assert!(xml.contains("<secret_access_key>s&lt;e&gt;cret</secret_access_key>"));
        assert_eq!(
            xml.matches("<skip_access_check>true</skip_access_check>")
                .count(),
            2
        );
        assert!(xml.contains("<allowed_disk>railway_backups</allowed_disk>"));
        assert!(xml.contains("<allowed_disk>railway_restore</allowed_disk>"));

        let only_restore = render_disks(None, Some(&location("dst"))).unwrap();
        assert!(!only_restore.contains("railway_backups"));
    }

    #[test]
    fn a_restore_gets_a_keeper_of_its_own_on_the_volume() {
        let xml = render_pass(Path::new("/var/lib/clickhouse/railway-restore-keeper"));
        assert!(xml.contains("<tcp_port>9181</tcp_port>"));
        assert!(xml.contains(
            "<log_storage_path>/var/lib/clickhouse/railway-restore-keeper/logs</log_storage_path>"
        ));
        assert!(xml.contains(
            "<server><id>1</id><hostname>localhost</hostname><port>9234</port></server>"
        ));
        assert!(xml.contains("<node><host>localhost</host><port>9181</port></node>"));
        assert!(xml.contains("<shard>1</shard>"));
        assert!(xml.contains("<replica>restore</replica>"));
    }

    #[test]
    fn a_new_volume_starts_with_a_full_backup() {
        assert_eq!(due(None, 1_000, &config(86400, Some(3600))), Due::Full);
    }

    #[test]
    fn incrementals_fill_the_time_between_two_fulls() {
        let config = config(86400, Some(3600));
        assert_eq!(due(Some(&state(0, 0)), 3_599, &config), Due::Wait(1));
        assert_eq!(due(Some(&state(0, 0)), 3_600, &config), Due::Incremental);
        assert_eq!(
            due(Some(&state(0, 3_600)), 5_000, &config),
            Due::Wait(2_200)
        );
        // The full wins when both are due.
        assert_eq!(due(Some(&state(0, 82_800)), 86_400, &config), Due::Full);
        // The next full is nearer than the next incremental.
        assert_eq!(
            due(Some(&state(0, 84_000)), 85_000, &config),
            Due::Wait(1_400)
        );
    }

    #[test]
    fn without_incrementals_only_the_full_is_awaited() {
        let config = config(86400, None);
        assert_eq!(due(Some(&state(0, 0)), 50_000, &config), Due::Wait(36_400));
        assert_eq!(due(Some(&state(0, 0)), 90_000, &config), Due::Full);
    }

    #[test]
    fn a_clock_set_back_waits_instead_of_backing_up() {
        let config = config(86400, Some(3600));
        assert_eq!(
            due(Some(&state(10_000, 10_000)), 5_000, &config),
            Due::Wait(8_600)
        );
    }

    #[test]
    fn stamps_are_utc_and_sort_by_time() {
        assert_eq!(stamp(0), "19700101T000000Z");
        assert_eq!(stamp(951_782_400), "20000229T000000Z");
        assert_eq!(stamp(1_796_686_200), "20261207T233000Z");
        assert_eq!(stamp(1_798_761_599), "20261231T235959Z");
        assert!(stamp(1_798_761_599) < stamp(1_798_761_600));
    }

    #[test]
    fn an_incremental_builds_on_the_full_of_its_folder() {
        assert_eq!(
            base_of("c/incr-20261208T003000Z").as_deref(),
            Some("c/full")
        );
        assert_eq!(base_of("a/b/c/incr-1").as_deref(), Some("a/b/c/full"));
        assert_eq!(base_of("c/full"), None);
        assert_eq!(base_of("incr-1"), None);
    }

    #[test]
    fn the_backup_names_the_user_databases_and_what_the_user_created_in_system() {
        const ACCESS: &str = "TABLE system.users, TABLE system.roles, \
             TABLE system.settings_profiles, TABLE system.row_policies, TABLE system.quotas, \
             TABLE system.functions";
        assert_eq!(
            backup_statement(&["app".into(), "default".into()], "c/full", None),
            format!(
                "BACKUP DATABASE `app`, DATABASE `default`, {ACCESS} \
                 TO Disk('railway_backups', 'c/full') SETTINGS async = 1"
            )
        );
        assert_eq!(
            backup_statement(&["app".into()], "c/incr-1", Some("c/full")),
            format!(
                "BACKUP DATABASE `app`, {ACCESS} TO Disk('railway_backups', 'c/incr-1') \
                 SETTINGS async = 1, base_backup = Disk('railway_backups', 'c/full')"
            )
        );
        // No user database at all: what the user created in system still is.
        assert!(backup_statement(&[], "c/full", None).starts_with("BACKUP TABLE system.users, "));
    }

    #[test]
    fn a_database_name_cannot_leave_its_quotes() {
        assert_eq!(quoted("my-db"), "`my-db`");
        assert_eq!(quoted("a`b"), "`a\\`b`");
        assert_eq!(quoted("a\\`b"), "`a\\\\\\`b`");
    }

    #[test]
    fn the_restore_reads_the_restore_disk_and_names_the_base() {
        assert_eq!(
            restore_statement("c/full"),
            "RESTORE ALL FROM Disk('railway_restore', 'c/full') \
             SETTINGS async = 1, allow_different_database_def = 1"
        );
        assert_eq!(
            restore_statement("c/incr-1"),
            "RESTORE ALL FROM Disk('railway_restore', 'c/incr-1') \
             SETTINGS async = 1, allow_different_database_def = 1, \
             base_backup = Disk('railway_restore', 'c/full')"
        );
    }

    #[test]
    fn a_restore_is_pending_until_the_volume_carries_its_marker() {
        let dir = tempfile::tempdir().unwrap();
        let restore = |target| RestoreConfig {
            location: location("src"),
            target,
            credentials: credentials(),
        };
        let named = restore(RestoreTarget::Backup("c/full".into()));
        let marked = |asked: &str, backup: &str| {
            let done = Restored {
                asked: asked.into(),
                backup: backup.into(),
                finished_at: 1,
            };
            write_json(&dir.path().join(RESTORE_MARKER), &done).unwrap();
        };
        assert_eq!(restore_state(dir.path(), None), RestoreState::NotAsked);
        assert_eq!(restore_state(dir.path(), Some(&named)), RestoreState::Pending);

        marked("c/full", "c/full");
        assert_eq!(restore_state(dir.path(), Some(&named)), RestoreState::Done);
        // A marker written when only names could be asked for.
        std::fs::write(
            dir.path().join(RESTORE_MARKER),
            r#"{"backup":"c/full","finished_at":1}"#,
        )
        .unwrap();
        assert_eq!(restore_state(dir.path(), Some(&named)), RestoreState::Done);

        marked("b/full", "b/full");
        assert_eq!(
            restore_state(dir.path(), Some(&named)),
            RestoreState::Other("b/full".into())
        );

        // A moment is done when the volume was restored for that moment,
        // whichever backup it was then.
        let at = restore(RestoreTarget::Time {
            asked: "2026-12-08T01:30:00.000Z".into(),
            stamp: "20261208T013000Z".into(),
        });
        assert_eq!(
            restore_state(dir.path(), Some(&at)),
            RestoreState::Other("b/full".into())
        );
        marked("2026-12-08T01:30:00.000Z", "c/incr-20261208T010000Z");
        assert_eq!(restore_state(dir.path(), Some(&at)), RestoreState::Done);
    }

    /// A bucket as the names in each of its folders, the folders listed so
    /// far, the index written to it and what was removed from it, in order.
    struct Listed {
        folders: Vec<(&'static str, Vec<&'static str>)>,
        asked: std::sync::Mutex<Vec<String>>,
        index: std::sync::Mutex<Option<String>>,
        removed: std::sync::Mutex<Vec<String>>,
    }

    impl Listed {
        fn is_removed(&self, path: &str) -> bool {
            self.removed
                .lock()
                .unwrap()
                .iter()
                .any(|gone| path == gone || path.starts_with(&format!("{gone}/")))
        }
    }

    #[allow(non_snake_case)]
    fn Listed(folders: Vec<(&'static str, Vec<&'static str>)>) -> Listed {
        Listed {
            folders,
            asked: Default::default(),
            index: Default::default(),
            removed: Default::default(),
        }
    }

    impl Bucket for Listed {
        async fn list(&self, folder: &str) -> Result<Vec<String>> {
            self.asked.lock().unwrap().push(folder.to_string());
            let mut names: Vec<String> = self
                .folders
                .iter()
                .find(|(name, _)| *name == folder)
                .map(|(_, names)| names.iter().map(|n| n.to_string()).collect())
                .unwrap_or_default();
            names.retain(|name| {
                !self.is_removed(&if folder.is_empty() {
                    name.clone()
                } else {
                    format!("{folder}/{name}")
                })
            });
            if folder.is_empty() && self.index.lock().unwrap().is_some() {
                names.push(INDEX.to_string());
            }
            Ok(names)
        }

        async fn read(&self, object: &str) -> Result<String> {
            assert_eq!(object, INDEX);
            self.index.lock().unwrap().clone().context("no such object")
        }

        async fn write(&self, object: &str, contents: &str) -> Result<()> {
            assert_eq!(object, INDEX);
            *self.index.lock().unwrap() = Some(contents.to_string());
            Ok(())
        }

        async fn remove(&self, path: &str, folder: bool) -> Result<()> {
            // As the bucket does: what is not there cannot be removed.
            let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
            let there = !self.is_removed(path)
                && self
                    .folders
                    .iter()
                    .any(|(listed, names)| *listed == parent && names.contains(&name));
            anyhow::ensure!(there, "no such path: {path}");
            anyhow::ensure!(
                folder == self.folders.iter().any(|(listed, _)| *listed == path),
                "{path} is {}a folder",
                if folder { "not " } else { "" }
            );
            self.removed.lock().unwrap().push(path.to_string());
            Ok(())
        }
    }

    fn bucket() -> Listed {
        Listed(vec![
            ("", vec!["20261207T000000Z", "20261208T000000Z", "20261209T000000Z", "notes"]),
            ("20261207T000000Z", vec!["full", "incr-20261207T010000Z", "incr-20261207T020000Z"]),
            ("20261207T000000Z/full", vec![".backup", "data", "metadata"]),
            ("20261207T000000Z/incr-20261207T010000Z", vec![".backup"]),
            // Cut short: no manifest.
            ("20261207T000000Z/incr-20261207T020000Z", vec!["data"]),
            ("20261208T000000Z", vec!["full", "incr-20261208T010000Z", "incr-latest"]),
            ("20261208T000000Z/full", vec![".backup", "data"]),
            ("20261208T000000Z/incr-20261208T010000Z", vec![".backup"]),
            // A full that never finished, and an incremental on top of it.
            ("20261209T000000Z", vec!["full", "incr-20261209T010000Z"]),
            ("20261209T000000Z/full", vec!["data"]),
            ("20261209T000000Z/incr-20261209T010000Z", vec![".backup"]),
        ])
    }

    #[tokio::test]
    async fn a_moment_gets_the_newest_complete_backup_at_or_before_it() {
        let bucket = bucket();
        for (stamp, backup) in [
            // Before the first backup: nothing to restore.
            ("20261206T235959Z", None),
            ("20261207T000000Z", Some("20261207T000000Z/full")),
            ("20261207T005959Z", Some("20261207T000000Z/full")),
            ("20261207T010000Z", Some("20261207T000000Z/incr-20261207T010000Z")),
            // The incremental of 02:00 has no manifest: the one before it.
            ("20261207T230000Z", Some("20261207T000000Z/incr-20261207T010000Z")),
            ("20261208T003000Z", Some("20261208T000000Z/full")),
            // The folder of the 9th has no full: the last backup of the 8th.
            ("20261209T120000Z", Some("20261208T000000Z/incr-20261208T010000Z")),
        ] {
            assert_eq!(
                newest_at(&bucket, stamp).await.unwrap().as_deref(),
                backup,
                "{stamp}"
            );
        }
        assert_eq!(newest_at(&Listed(vec![]), "20261209T120000Z").await.unwrap(), None);
    }

    #[tokio::test]
    async fn the_index_lists_the_complete_backups_oldest_first() {
        let bucket = bucket();
        assert_eq!(write_index(&bucket, None).await.unwrap().0, 4);
        let written = bucket.index.lock().unwrap().clone().unwrap();
        assert_eq!(
            written,
            r#"{"backups":[{"name":"20261207T000000Z/full","takenAt":"2026-12-07T00:00:00Z"},{"name":"20261207T000000Z/incr-20261207T010000Z","takenAt":"2026-12-07T01:00:00Z"},{"name":"20261208T000000Z/full","takenAt":"2026-12-08T00:00:00Z"},{"name":"20261208T000000Z/incr-20261208T010000Z","takenAt":"2026-12-08T01:00:00Z"}]}"#
        );
        // What a restore to a moment finds is the last one listed at or
        // before it.
        let index: Index = serde_json::from_str(&written).unwrap();
        for stamp in ["20261207T005959Z", "20261207T230000Z", "20261209T120000Z"] {
            let listed = index
                .backups
                .iter()
                .rfind(|backup| backup.taken_at <= rfc3339(stamp))
                .map(|backup| backup.name.clone());
            assert_eq!(listed, newest_at(&bucket, stamp).await.unwrap(), "{stamp}");
        }
        assert_eq!(write_index(&Listed(vec![]), None).await.unwrap().0, 0);
    }

    #[tokio::test]
    async fn an_index_is_brought_up_to_date_from_its_newest_folder_on() {
        let mut bucket = bucket();
        write_index(&bucket, None).await.unwrap();
        // The folder of the 7th is gone, the one of the 8th got another
        // incremental, and the 9th has its full now.
        bucket
            .folders
            .retain(|(name, _)| !name.starts_with("20261207T000000Z"));
        bucket.folders[0]
            .1
            .retain(|name| *name != "20261207T000000Z");
        bucket
            .folders
            .push(("20261208T000000Z/incr-20261208T020000Z", vec![".backup"]));
        for (name, names) in bucket.folders.iter_mut() {
            match *name {
                "20261208T000000Z" => names.push("incr-20261208T020000Z"),
                "20261209T000000Z/full" => names.push(".backup"),
                _ => {}
            }
        }
        bucket.asked.lock().unwrap().clear();
        assert_eq!(write_index(&bucket, None).await.unwrap().0, 5);
        let index: Index =
            serde_json::from_str(&bucket.index.lock().unwrap().clone().unwrap()).unwrap();
        let names: Vec<&str> = index.backups.iter().map(|b| b.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "20261208T000000Z/full",
                "20261208T000000Z/incr-20261208T010000Z",
                "20261208T000000Z/incr-20261208T020000Z",
                "20261209T000000Z/full",
                "20261209T000000Z/incr-20261209T010000Z",
            ]
        );
        // A backup the index already names is not looked at again.
        assert_eq!(
            *bucket.asked.lock().unwrap(),
            [
                "",
                "20261208T000000Z",
                "20261208T000000Z/incr-20261208T020000Z",
                "20261209T000000Z",
                "20261209T000000Z/full",
                "20261209T000000Z/incr-20261209T010000Z",
            ]
        );

        // An index that cannot be read is built again.
        *bucket.index.lock().unwrap() = Some("{".into());
        assert_eq!(write_index(&bucket, None).await.unwrap().0, 5);
    }

    /// Three days of backups, and a full that never finished before them.
    fn week() -> Listed {
        Listed(vec![
            (
                "",
                vec![
                    "20261204T000000Z",
                    "20261205T000000Z",
                    "20261206T000000Z",
                    "20261207T000000Z",
                    "notes",
                ],
            ),
            ("20261204T000000Z", vec!["full"]),
            ("20261204T000000Z/full", vec!["data"]),
            ("20261205T000000Z", vec!["full", "incr-20261205T120000Z"]),
            ("20261205T000000Z/full", vec![".backup", "data"]),
            ("20261205T000000Z/incr-20261205T120000Z", vec![".backup"]),
            ("20261206T000000Z", vec!["full", "incr-20261206T120000Z"]),
            ("20261206T000000Z/full", vec![".backup", "data"]),
            ("20261206T000000Z/incr-20261206T120000Z", vec![".backup"]),
            ("20261207T000000Z", vec!["full"]),
            ("20261207T000000Z/full", vec![".backup", "data"]),
        ])
    }

    fn names_in(bucket: &Listed) -> Vec<String> {
        let index: Index =
            serde_json::from_str(&bucket.index.lock().unwrap().clone().unwrap()).unwrap();
        index.backups.into_iter().map(|b| b.name).collect()
    }

    #[tokio::test]
    async fn folders_older_than_the_full_a_restore_to_the_cutoff_reads_are_removed() {
        // The cutoff falls in the 6th: a restore to it reads the full of the
        // 6th, so the 6th stays whole and what is older goes, the folder
        // that never held a backup included.
        let bucket = week();
        let (backups, old) = write_index(&bucket, Some("20261206T180000Z"))
            .await
            .unwrap();
        assert_eq!(old, ["20261204T000000Z", "20261205T000000Z"]);
        assert_eq!(backups, 3);
        assert_eq!(
            names_in(&bucket),
            [
                "20261206T000000Z/full",
                "20261206T000000Z/incr-20261206T120000Z",
                "20261207T000000Z/full",
            ]
        );
        // The list stops naming them before anything is removed.
        assert!(bucket.removed.lock().unwrap().is_empty());
        remove_folders(&bucket, &old).await.unwrap();
        assert_eq!(
            *bucket.removed.lock().unwrap(),
            [
                // No manifest to remove in a full that never finished.
                "20261204T000000Z",
                "20261205T000000Z/full/.backup",
                "20261205T000000Z",
            ]
        );
        // Nothing more to do the next time, and the list is left alone.
        let before = bucket.index.lock().unwrap().clone();
        let (backups, old) = write_index(&bucket, Some("20261206T180000Z"))
            .await
            .unwrap();
        assert_eq!((backups, old.len()), (3, 0));
        assert_eq!(*bucket.index.lock().unwrap(), before);
    }

    #[tokio::test]
    async fn the_newest_full_backup_stays_whatever_the_cutoff() {
        for (cutoff, old) in [
            // Before every backup: all of them are within reach.
            ("20261203T000000Z", vec![]),
            // The 4th never finished: it is not what a restore would read.
            ("20261204T120000Z", vec![]),
            ("20261205T000000Z", vec!["20261204T000000Z"]),
            // A clock far ahead leaves the newest full backup.
            (
                "20270101T000000Z",
                vec!["20261204T000000Z", "20261205T000000Z", "20261206T000000Z"],
            ),
        ] {
            let bucket = week();
            assert_eq!(
                write_index(&bucket, Some(cutoff)).await.unwrap().1,
                old,
                "{cutoff}"
            );
        }
        // Without a cutoff every backup is kept.
        let bucket = week();
        assert_eq!(write_index(&bucket, None).await.unwrap(), (5, vec![]));
    }

    #[tokio::test]
    async fn a_removal_cut_short_is_finished_the_next_time() {
        let bucket = week();
        let (_, old) = write_index(&bucket, Some("20261206T180000Z"))
            .await
            .unwrap();
        // The manifest of the 5th went, and then the removal stopped.
        bucket
            .removed
            .lock()
            .unwrap()
            .push("20261205T000000Z/full/.backup".into());
        assert_eq!(old.len(), 2);
        // The folder is still in the bucket and no longer in the list: it is
        // asked for again, and a restore to the 5th finds no backup in it.
        let (backups, old) = write_index(&bucket, Some("20261206T180000Z"))
            .await
            .unwrap();
        assert_eq!(backups, 3);
        assert_eq!(old, ["20261204T000000Z", "20261205T000000Z"]);
        assert_eq!(newest_at(&bucket, "20261205T180000Z").await.unwrap(), None);
        remove_folders(&bucket, &old).await.unwrap();
        assert_eq!(
            bucket.removed.lock().unwrap()[1..],
            ["20261204T000000Z", "20261205T000000Z"]
        );
        // An index lost at that point is built again without them.
        *bucket.index.lock().unwrap() = None;
        assert_eq!(
            write_index(&bucket, Some("20261206T180000Z")).await.unwrap(),
            (3, vec![])
        );
    }

    #[test]
    fn a_stamp_is_a_moment_the_way_backups_are_named() {
        assert!(is_stamp("20261207T233000Z"));
        for name in ["", "full", "20261207T233000", "20261207 233000Z", "2026-12-07T23:30Z"] {
            assert!(!is_stamp(name), "{name:?}");
        }
    }

    #[test]
    fn the_schedule_survives_on_the_volume() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STATE_FILE);
        assert_eq!(read_json::<State>(&path), None);
        write_json(&path, &state(1, 2)).unwrap();
        assert_eq!(read_json::<State>(&path), Some(state(1, 2)));
        std::fs::write(&path, "not json").unwrap();
        assert_eq!(read_json::<State>(&path), None);
        // A file written before the target was recorded names no target.
        std::fs::write(&path, r#"{"chain":"c","full_at":1,"last_at":2}"#).unwrap();
        assert_eq!(
            read_json::<State>(&path).map(|state| state.target),
            Some(String::new())
        );
    }
}
