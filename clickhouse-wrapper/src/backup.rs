//! Backups to a bucket, and a restore from one.
//!
//! **Where.** The bucket is declared to the server as an `s3_plain` disk in a
//! drop-in of its own, so the credentials stay in a file only the server
//! reads: a `BACKUP ... TO S3(url, key, secret)` would put the key in
//! `system.backups` and in the query log. The disk skips the access check at
//! startup; with it, a wrong credential or a missing bucket stops the
//! database from booting.
//!
//! **What.** `BACKUP ALL` without the server's own log tables
//! (`system.query_log` and the like): they are large, they are not the
//! user's data, and a restore refuses a table that already has rows. Users,
//! roles, grants and SQL functions are in the backup.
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
//! a backup early and a new volume starts with a full one. A backup that
//! fails is tried again under a new name; what it left in the bucket has no
//! `.backup` file and is not a backup.
//!
//! **Restore.** With `CLICKHOUSE_RESTORE_FROM_*` and
//! `CLICKHOUSE_RESTORE_BACKUP=<folder>/<backup>`, the server restores that
//! backup once it answers, and a marker on the volume keeps it from doing so
//! again. The base of an incremental is named in the query: the incremental
//! records it under the source's disk name, which the restoring server does
//! not have. It is meant for a new service with an empty volume: ClickHouse
//! refuses to restore over a table that holds rows. Backups of this service
//! start only after its restore finished.

use crate::client::Client;
use crate::config::{BackupConfig, Config, RestoreConfig, S3Location};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

pub const DROP_IN_NAME: &str = "railway-backup.xml";
pub const BACKUP_DISK: &str = "railway_backups";
pub const RESTORE_DISK: &str = "railway_restore";
const STATE_FILE: &str = ".railway-backup.json";
const RESTORE_MARKER: &str = ".railway-restore.json";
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

const FULL: &str = "full";
const INCREMENTAL_PREFIX: &str = "incr-";

fn disk(name: &str, backup: &str) -> String {
    format!("Disk('{name}', '{backup}')")
}

/// The full backup an incremental was taken on top of; `None` for a backup
/// that is not named as an incremental.
pub fn base_of(backup: &str) -> Option<String> {
    let (chain, name) = backup.rsplit_once('/')?;
    name.starts_with(INCREMENTAL_PREFIX)
        .then(|| format!("{chain}/{FULL}"))
}

/// `excluded` are tables of the `system` database to leave out.
pub fn backup_statement(excluded: &[String], backup: &str, base: Option<&str>) -> String {
    let mut sql = String::from("BACKUP ALL");
    if !excluded.is_empty() {
        let tables: Vec<String> = excluded.iter().map(|t| format!("system.{t}")).collect();
        sql.push_str(&format!(" EXCEPT TABLES {}", tables.join(", ")));
    }
    sql.push_str(&format!(" TO {} SETTINGS async = 1", disk(BACKUP_DISK, backup)));
    if let Some(base) = base {
        sql.push_str(&format!(", base_backup = {}", disk(BACKUP_DISK, base)));
    }
    sql
}

pub fn restore_statement(backup: &str) -> String {
    let mut sql = format!(
        "RESTORE ALL FROM {} SETTINGS async = 1",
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

#[derive(Debug, Serialize, Deserialize)]
struct Restored {
    backup: String,
    finished_at: u64,
}

pub struct Runner {
    client: Client,
    data_dir: PathBuf,
    backup: Option<BackupConfig>,
    restore: Option<RestoreConfig>,
}

impl Runner {
    /// `None` when there is nothing to back up or restore.
    pub fn new(config: &Config) -> Option<Self> {
        let credentials = config
            .backup
            .as_ref()
            .map(|b| &b.credentials)
            .or(config.restore.as_ref().map(|r| &r.credentials))?;
        Some(Self {
            client: Client::new(config.http_port, &credentials.user, &credentials.password),
            data_dir: config.data_dir.clone(),
            backup: config.backup.clone(),
            restore: config.restore.clone(),
        })
    }

    /// Start one operation and wait for it to end.
    async fn run(&self, statement: &str, done: &str) -> Result<Progress> {
        let started = self.client.query(&format!("{statement} FORMAT TSV")).await?;
        let id = started.split('\t').next().unwrap_or_default().trim();
        if id.is_empty() || !id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            bail!("the server gave no operation id");
        }
        loop {
            tokio::time::sleep(POLL).await;
            let row = self
                .client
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
                bail!("{}", progress.error.lines().next().unwrap_or(&progress.status));
            }
        }
    }

    async fn wait_for_server(&self) {
        while self.client.query("SELECT 1").await.is_err() {
            tokio::time::sleep(POLL).await;
        }
    }

    /// `Ok(true)` when the volume holds the backup asked for.
    async fn restore(&self, restore: &RestoreConfig) -> Result<bool> {
        let marker = self.data_dir.join(RESTORE_MARKER);
        if let Some(done) = read_json::<Restored>(&marker) {
            if done.backup == restore.backup {
                info!(backup = %restore.backup, "restore: already done on this volume");
                return Ok(true);
            }
            warn!(
                restored = %done.backup,
                asked = %restore.backup,
                "restore: this volume was already restored from another backup; nothing is restored again"
            );
            return Ok(false);
        }
        info!(backup = %restore.backup, "restore: started");
        let started = now();
        let progress = self
            .run(&restore_statement(&restore.backup), "RESTORED")
            .await?;
        write_json(
            &marker,
            &Restored {
                backup: restore.backup.clone(),
                finished_at: now(),
            },
        )?;
        info!(
            backup = %restore.backup,
            files = %progress.files,
            bytes = %progress.bytes,
            seconds = now().saturating_sub(started),
            "restore: finished"
        );
        Ok(true)
    }

    async fn excluded_tables(&self) -> Result<Vec<String>> {
        let tables = self
            .client
            .query(
                "SELECT name FROM system.tables WHERE database = 'system' \
                 AND engine LIKE '%MergeTree%' ORDER BY name FORMAT TSV",
            )
            .await?;
        Ok(tables
            .lines()
            .map(str::trim)
            .filter(|name| crate::replication::is_plain_name(name))
            .map(str::to_string)
            .collect())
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
        let excluded = self.excluded_tables().await?;
        let progress = self
            .run(
                &backup_statement(&excluded, &name, base_of(&name).as_deref()),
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

    /// Run for the life of the container.
    pub async fn run_forever(self) {
        self.wait_for_server().await;
        if let Some(restore) = &self.restore {
            match self.restore(restore).await {
                Ok(true) => {}
                Ok(false) => return,
                Err(e) => {
                    error!(backup = %restore.backup, error = %format!("{e:#}"), "restore: failed");
                    return;
                }
            }
        }
        let Some(backup) = &self.backup else {
            return;
        };
        let retry_after = RETRY_AFTER
            .min(backup.full_every)
            .min(backup.incremental_every.unwrap_or(u64::MAX));
        let mut state: Option<State> = read_json(&self.data_dir.join(STATE_FILE));
        loop {
            let chain = match due(state.as_ref(), now(), backup) {
                Due::Wait(secs) => {
                    tokio::time::sleep(Duration::from_secs(secs.clamp(1, MAX_SLEEP))).await;
                    continue;
                }
                Due::Full => None,
                Due::Incremental => state.as_ref(),
            };
            match self.back_up(chain).await {
                Ok(next) => state = Some(next),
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

    fn config(full_every: u64, incremental_every: Option<u64>) -> BackupConfig {
        BackupConfig {
            location: location("b"),
            full_every,
            incremental_every,
            credentials: Credentials {
                user: "default".into(),
                password: "pw".into(),
            },
        }
    }

    fn state(full_at: u64, last_at: u64) -> State {
        State {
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
        assert_eq!(xml.matches("<skip_access_check>true</skip_access_check>").count(), 2);
        assert!(xml.contains("<allowed_disk>railway_backups</allowed_disk>"));
        assert!(xml.contains("<allowed_disk>railway_restore</allowed_disk>"));

        let only_restore = render_disks(None, Some(&location("dst"))).unwrap();
        assert!(!only_restore.contains("railway_backups"));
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
        assert_eq!(due(Some(&state(0, 3_600)), 5_000, &config), Due::Wait(2_200));
        // The full wins when both are due.
        assert_eq!(due(Some(&state(0, 82_800)), 86_400, &config), Due::Full);
        // The next full is nearer than the next incremental.
        assert_eq!(due(Some(&state(0, 84_000)), 85_000, &config), Due::Wait(1_400));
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
        assert_eq!(due(Some(&state(10_000, 10_000)), 5_000, &config), Due::Wait(8_600));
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
    fn the_backup_leaves_out_the_log_tables_and_builds_on_its_base() {
        assert_eq!(
            backup_statement(&[], "c/full", None),
            "BACKUP ALL TO Disk('railway_backups', 'c/full') SETTINGS async = 1"
        );
        assert_eq!(
            backup_statement(
                &["query_log".into(), "trace_log".into()],
                "c/incr-1",
                Some("c/full")
            ),
            "BACKUP ALL EXCEPT TABLES system.query_log, system.trace_log \
             TO Disk('railway_backups', 'c/incr-1') \
             SETTINGS async = 1, base_backup = Disk('railway_backups', 'c/full')"
        );
    }

    #[test]
    fn an_incremental_builds_on_the_full_of_its_folder() {
        assert_eq!(base_of("c/incr-20261208T003000Z").as_deref(), Some("c/full"));
        assert_eq!(base_of("a/b/c/incr-1").as_deref(), Some("a/b/c/full"));
        assert_eq!(base_of("c/full"), None);
        assert_eq!(base_of("incr-1"), None);
    }

    #[test]
    fn the_restore_reads_the_restore_disk_and_names_the_base() {
        assert_eq!(
            restore_statement("c/full"),
            "RESTORE ALL FROM Disk('railway_restore', 'c/full') SETTINGS async = 1"
        );
        assert_eq!(
            restore_statement("c/incr-1"),
            "RESTORE ALL FROM Disk('railway_restore', 'c/incr-1') \
             SETTINGS async = 1, base_backup = Disk('railway_restore', 'c/full')"
        );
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
    }
}
