//! Users and roles made with SQL, in a cluster.
//!
//! `CREATE USER`, `CREATE ROLE` and `GRANT` write to the server's access
//! storage. Upstream's is a directory on the volume, so with two replicas a
//! user made on one cannot log in on the other, and the edge sends a client
//! to either.
//!
//! With replication on, the wrapper puts a storage in Keeper ahead of that
//! directory (`render_user_directories`): what is made from then on exists on
//! every replica. Three things are left, and `Keeper` does them on each
//! replica, for the life of the container:
//!
//! - **In.** What the server had in its directory before (it was standalone)
//!   is moved to Keeper with `MOVE ... TO replicated`, the statement
//!   ClickHouse has for it. The entity keeps its id. The order is not free
//!   (`KINDS`): the server strips, from what stays in a storage, every
//!   mention of what leaves it. A server before 23.8 has no such statement:
//!   there the wrapper writes each entity to Keeper itself (`move_by_hand`),
//!   at the start that registers the databases (registration.rs), and takes
//!   it out of the directory before the start that follows (`drop_moved`).
//! - **A copy on the volume** of what Keeper holds. Keeper's storage has none
//!   of its own, and replication can be turned off with the Keeper nodes
//!   already gone.
//! - **Out** (`restore_offline`), before the server starts with replication
//!   off: the copy goes back into the directory, in the files the server
//!   itself writes there (Keeper holds an entity as the same text), and the
//!   server is told to read the directory again
//!   (`need_rebuild_lists.mark`, the file it leaves for itself when its
//!   lists are stale).

use crate::client::Client;
use crate::registration::{children, create, escape_for_file_name, value};
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing::{error, info, warn};

/// Where the replicated storage keeps its entities in Keeper.
pub const KEEPER_PATH: &str = "/clickhouse/access";
/// The names ClickHouse gives the two storages (`system.user_directories`).
const REPLICATED: &str = "replicated";
const LOCAL: &str = "local_directory";
/// The server's own directory, under the data directory.
const LOCAL_DIR: &str = "access";
/// The copy of what Keeper holds, under the data directory.
const COPY_DIR: &str = "railway-access";
const REBUILD_MARK: &str = "need_rebuild_lists.mark";
/// The first release with `MOVE ... TO <storage>`.
const FIRST_RELEASE_WITH_MOVE: (u32, u32) = (23, 8);
/// The ids `move_by_hand` wrote to Keeper and the directory still holds, one
/// a line, under the data directory.
const MOVED_LIST: &str = "railway-access-moved";

/// Whether the server has a statement that moves an entity to Keeper. A
/// release that cannot be read is taken for a current one.
pub fn moved_by_statement(release: Option<(u32, u32)>) -> bool {
    release.is_none_or(|release| release >= FIRST_RELEASE_WITH_MOVE)
}

/// The storages of a replica, in the order the server asks them: the users
/// of the configuration files, Keeper, then the directory on the volume. A
/// new entity goes to the first one that can be written, which is Keeper.
/// The directory stays so that what could not be moved still logs in here.
pub fn render_user_directories() -> String {
    format!(
        "    <user_directories replace=\"replace\">\n\
         \x20       <users_xml>\n\
         \x20           <path>users.xml</path>\n\
         \x20       </users_xml>\n\
         \x20       <replicated>\n\
         \x20           <zookeeper_path>{KEEPER_PATH}</zookeeper_path>\n\
         \x20       </replicated>\n\
         \x20       <local_directory>\n\
         \x20           <path>/var/lib/clickhouse/{LOCAL_DIR}/</path>\n\
         \x20       </local_directory>\n\
         \x20   </user_directories>\n"
    )
}

fn identifier(text: &str) -> String {
    format!("`{}`", text.replace('\\', "\\\\").replace('`', "\\`"))
}

fn unhex(text: &str) -> Option<String> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let bytes = (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// The kinds of entity, in the order they are moved. A `MOVE` takes an
/// entity out of one storage and puts it in the other, and taking it out
/// strips every mention of it from what is still there: a role moved before
/// the user that has it leaves the user without the role (26.8 and 26.11 do
/// it, 25.8 does not).
/// So what points goes before what it points at: policies and quotas name
/// users and roles, users name roles and profiles, roles name profiles. One
/// statement moves a whole kind, which keeps what its entities say of each
/// other (a role granted to a role).
const KINDS: &[&str] = &["ROW POLICY", "QUOTA", "USER", "ROLE", "SETTINGS PROFILE"];

/// Every entity of the directory on the volume: the kind, then the name (a
/// row policy's is its short name, database and table). Names come back in
/// hex: a name is free text.
const LOCAL_ENTITIES: &str = "\
    SELECT 'ROW POLICY', hex(short_name), hex(database), hex(table) FROM system.row_policies WHERE storage = 'local_directory' \
    UNION ALL SELECT 'QUOTA', hex(name), '', '' FROM system.quotas WHERE storage = 'local_directory' \
    UNION ALL SELECT 'USER', hex(name), '', '' FROM system.users WHERE storage = 'local_directory' \
    UNION ALL SELECT 'ROLE', hex(name), '', '' FROM system.roles WHERE storage = 'local_directory' \
    UNION ALL SELECT 'SETTINGS PROFILE', hex(name), '', '' FROM system.settings_profiles WHERE storage = 'local_directory' \
    FORMAT TSV";

/// A profile says who it applies to (`TO`), and a user says which profile it
/// has: with both in the directory no order keeps both, so nothing is moved
/// while a profile there applies to someone.
const LOCAL_PROFILES_APPLIED: &str = "\
    SELECT name FROM system.settings_profiles WHERE storage = 'local_directory' \
    AND (apply_to_all OR notEmpty(apply_to_list) OR notEmpty(apply_to_except)) FORMAT TSV";

/// The `MOVE` statements for the answer to `LOCAL_ENTITIES`, one a kind, in
/// the order of `KINDS`. A line that cannot be read is an error, not a line
/// to skip: moving the rest would cost the entity left behind its mentions.
pub fn moves(answer: &str) -> Result<Vec<String>> {
    let mut subjects: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for line in answer.lines() {
        let mut fields = line.split('\t');
        let parsed = (|| {
            let named = fields.next()?;
            let kind = *KINDS.iter().find(|kind| **kind == named)?;
            let name = identifier(&unhex(fields.next()?)?);
            let (database, table) = (unhex(fields.next()?)?, unhex(fields.next()?)?);
            Some((kind, match kind {
                "ROW POLICY" => format!("{name} ON {}.{}", identifier(&database), identifier(&table)),
                _ => name,
            }))
        })();
        let (kind, subject) = parsed.with_context(|| format!("cannot read the entity {line:?}"))?;
        subjects.entry(kind).or_default().push(subject);
    }
    Ok(KINDS
        .iter()
        .filter_map(|kind| Some(format!("MOVE {kind} {} TO {REPLICATED}", subjects.get(kind)?.join(", "))))
        .collect())
}

/// What Keeper holds, from `SELECT name, hex(value)` over its `uuid` node:
/// the id of each entity and its definition.
pub fn entities(answer: &str) -> BTreeMap<String, String> {
    answer
        .lines()
        .filter_map(|line| {
            let (id, value) = line.split_once('\t')?;
            Some((id.to_string(), unhex(value)?)).filter(|(id, _)| is_uuid(id))
        })
        .collect()
}

fn entity_file(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("{id}.sql"))
}

/// The ids of the entity files in a directory.
fn ids_in(dir: &Path) -> BTreeSet<String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeSet::new();
    };
    entries
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            Some(name.strip_suffix(".sql")?.to_string()).filter(|id| is_uuid(id))
        })
        .collect()
}

/// Make the copy on the volume equal to what Keeper holds. Returns how many
/// files changed.
pub fn save_copy(data_dir: &Path, held: &BTreeMap<String, String>) -> Result<usize> {
    let dir = data_dir.join(COPY_DIR);
    std::fs::create_dir_all(&dir).with_context(|| format!("failed to create {}", dir.display()))?;
    let mut changed = 0;
    for (id, definition) in held {
        let path = entity_file(&dir, id);
        if std::fs::read_to_string(&path).ok().as_deref() != Some(definition.as_str()) {
            // Written aside and renamed: a copy cut short by a stop must not
            // be what a later start puts back.
            let aside = dir.join(format!("{id}.tmp"));
            std::fs::write(&aside, definition)
                .with_context(|| format!("failed to write {}", aside.display()))?;
            std::fs::rename(&aside, &path)
                .with_context(|| format!("failed to write {}", path.display()))?;
            changed += 1;
        }
    }
    for id in ids_in(&dir).iter().filter(|id| !held.contains_key(*id)) {
        std::fs::remove_file(entity_file(&dir, id))
            .with_context(|| format!("failed to remove the copy of {id}"))?;
        changed += 1;
    }
    Ok(changed)
}

/// Before a start with replication off: put the copy of what Keeper held back
/// in the server's directory. An entity the directory already has stays as it
/// is there. The copy is removed after: from here on the directory is the
/// truth, and a user dropped later must not come back.
pub fn restore_offline(data_dir: &Path) -> Result<usize> {
    let copy = data_dir.join(COPY_DIR);
    if !copy.is_dir() {
        return Ok(0);
    }
    let local = data_dir.join(LOCAL_DIR);
    std::fs::create_dir_all(&local)
        .with_context(|| format!("failed to create {}", local.display()))?;
    let already = ids_in(&local);
    let mut written = vec![];
    for id in ids_in(&copy).iter().filter(|id| !already.contains(*id)) {
        let path = entity_file(&local, id);
        std::fs::copy(entity_file(&copy, id), &path)
            .with_context(|| format!("failed to write {}", path.display()))?;
        written.push(path);
    }
    if !written.is_empty() {
        let mark = local.join(REBUILD_MARK);
        std::fs::write(&mark, "").with_context(|| format!("failed to write {}", mark.display()))?;
        written.push(mark);
        crate::tls::hand_to_server_user(&local, &written.iter().collect::<Vec<_>>())?;
        info!(entities = written.len() - 1, "users and roles of the cluster are back in the local directory");
    }
    std::fs::remove_dir_all(&copy).with_context(|| format!("failed to remove {}", copy.display()))?;
    Ok(written.len().saturating_sub(1))
}

/// Every entity of the directory on the volume for `move_by_hand`: the
/// letter of its kind in Keeper, its id, its name in hex (a row policy's is
/// its full name, as Keeper lists it). The directory was named with a space
/// before 23.8.
const LOCAL_BY_ID: &str = "\
    SELECT 'P', toString(id), hex(name) FROM system.row_policies WHERE storage IN ('local directory', 'local_directory') \
    UNION ALL SELECT 'Q', toString(id), hex(name) FROM system.quotas WHERE storage IN ('local directory', 'local_directory') \
    UNION ALL SELECT 'U', toString(id), hex(name) FROM system.users WHERE storage IN ('local directory', 'local_directory') \
    UNION ALL SELECT 'R', toString(id), hex(name) FROM system.roles WHERE storage IN ('local directory', 'local_directory') \
    UNION ALL SELECT 'S', toString(id), hex(name) FROM system.settings_profiles WHERE storage IN ('local directory', 'local_directory') \
    FORMAT TSV";

/// What Keeper holds: the id of each entity and its definition.
fn held_query() -> String {
    format!("SELECT name, hex(value) FROM system.zookeeper WHERE path = '{KEEPER_PATH}/uuid' FORMAT TSV")
}

/// The answer to `LOCAL_BY_ID`: the node of the kind in Keeper, the id, the
/// name. A line that cannot be read is an error, not a line to skip.
pub fn local_by_id(answer: &str) -> Result<Vec<(String, String, String)>> {
    answer
        .lines()
        .map(|line| {
            let mut fields = line.split('\t');
            let parsed = (|| {
                let kind = fields.next().filter(|kind| ["P", "Q", "U", "R", "S"].contains(kind))?;
                let id = fields.next().filter(|id| is_uuid(id))?;
                Some((format!("{KEEPER_PATH}/{kind}"), id.to_string(), unhex(fields.next()?)?))
            })();
            parsed.with_context(|| format!("cannot read the entity {line:?}"))
        })
        .collect()
}

/// On a server with no `MOVE` statement: write to Keeper what the directory
/// on the volume holds, the way the server's own storage lays an entity out
/// there (its definition under `uuid/<id>`, the text of its file, and its id
/// under the node of its kind, by name). The id is kept, so what the entities
/// say of each other holds. Needs a start that may write to Keeper through
/// the server (registration.rs). The directory keeps its files until
/// `drop_moved`: the server has them loaded.
///
/// An entity is left in the directory, with a warning, when Keeper has
/// another under its name or its id. Returns how many are in Keeper now.
pub async fn move_by_hand(client: &Client, data_dir: &Path) -> Result<usize> {
    let local = local_by_id(&client.query(LOCAL_BY_ID).await?)?;
    if local.is_empty() {
        return Ok(0);
    }
    let held = entities(&client.query(&held_query()).await?);
    let by_id = format!("{KEEPER_PATH}/uuid");
    let mut moved = vec![];
    for (kind, id, name) in &local {
        let path = entity_file(&data_dir.join(LOCAL_DIR), id);
        let definition =
            std::fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?;
        match held.get(id) {
            Some(theirs) if *theirs == definition => {}
            Some(_) => {
                warn!(name, "{LOCAL} keeps an entity Keeper holds another definition of");
                continue;
            }
            None => {
                let node = escape_for_file_name(name);
                if children(client, kind).await?.contains(&node) {
                    warn!(name, "{LOCAL} keeps an entity Keeper has another of the same name for");
                    continue;
                }
                create(client, &[(&by_id, id, &definition), (kind, &node, id)]).await?;
                if value(client, &by_id, id).await? != definition {
                    bail!("the definition of {name} in Keeper is not the one on the volume");
                }
                info!(name, "written to the cluster's storage in Keeper");
            }
        }
        moved.push(id.as_str());
    }
    let list = data_dir.join(MOVED_LIST);
    std::fs::write(&list, moved.join("\n")).with_context(|| format!("failed to write {}", list.display()))?;
    save_copy(data_dir, &entities(&client.query(&held_query()).await?))?;
    Ok(moved.len())
}

/// Before a start with replication on: take out of the server's directory
/// what `move_by_hand` wrote to Keeper, and tell the server to read the
/// directory again. Returns how many files went.
pub fn drop_moved(data_dir: &Path) -> Result<usize> {
    let list = data_dir.join(MOVED_LIST);
    let Ok(ids) = std::fs::read_to_string(&list) else {
        return Ok(0);
    };
    let local = data_dir.join(LOCAL_DIR);
    let mut removed = 0;
    for id in ids.lines().filter(|id| is_uuid(id)) {
        match std::fs::remove_file(entity_file(&local, id)) {
            Ok(()) => removed += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("failed to remove {id} from {}", local.display())),
        }
    }
    if removed > 0 {
        let mark = local.join(REBUILD_MARK);
        std::fs::write(&mark, "").with_context(|| format!("failed to write {}", mark.display()))?;
        crate::tls::hand_to_server_user(&local, &[&mark])?;
        info!(entities = removed, "users and roles now in Keeper are out of the local directory");
    }
    std::fs::remove_file(&list).with_context(|| format!("failed to remove {}", list.display()))?;
    Ok(removed)
}

/// Before a start with replication off: what `move_by_hand` listed stays in
/// the directory.
pub fn forget_moved(data_dir: &Path) -> Result<()> {
    match std::fs::remove_file(data_dir.join(MOVED_LIST)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e).context("failed to remove the list of moved users"),
        _ => Ok(()),
    }
}

/// Moves what the local directory holds into Keeper, and keeps the copy of
/// what Keeper holds.
pub struct Keeper {
    client: Client,
    data_dir: PathBuf,
    /// Whether the server has `MOVE`; without it `move_by_hand` moves.
    by_statement: bool,
    /// The last reason nothing was moved, so that it is reported once.
    refused: Option<String>,
}

impl Keeper {
    pub fn new(client: Client, data_dir: &Path, by_statement: bool) -> Self {
        Self {
            client,
            data_dir: data_dir.to_path_buf(),
            by_statement,
            refused: None,
        }
    }

    /// Move every kind, in order, and say why if something stays. The first
    /// statement that fails ends it: a kind moved past one that stayed would
    /// cost the one that stayed its mentions.
    async fn move_in(&self, statements: Vec<String>) -> Result<Option<String>> {
        let applied = self.client.query(LOCAL_PROFILES_APPLIED).await?;
        if let Some(profile) = applied.lines().next() {
            return Ok(Some(format!(
                "settings profile {profile} applies TO users or roles: give it with ALTER USER ... SETTINGS PROFILE, then ALTER SETTINGS PROFILE ... TO NONE"
            )));
        }
        for statement in statements {
            if let Err(e) = self.client.query(&statement).await {
                return Ok(Some(format!("{statement}: {e:#}")));
            }
            info!(statement, "moved to the cluster's storage in Keeper");
        }
        Ok(None)
    }

    async fn pass(&mut self) -> Result<()> {
        let statements = match self.by_statement {
            true => moves(&self.client.query(LOCAL_ENTITIES).await?)?,
            false => vec![],
        };
        let kept = match statements.is_empty() {
            true => None,
            false => self.move_in(statements).await?,
        };
        // What stays in the directory is known to this replica alone. Said
        // once a reason, and tried again every pass.
        if let Some(reason) = kept.as_ref().filter(|reason| self.refused.as_ref() != Some(*reason)) {
            warn!(reason, "{LOCAL} keeps users or roles the other replicas do not have");
        }
        self.refused = kept;
        save_copy(&self.data_dir, &entities(&self.client.query(&held_query()).await?))?;
        Ok(())
    }

    pub async fn run_forever(mut self) {
        let mut failures = 0u32;
        let mut passed = false;
        loop {
            match self.pass().await {
                Ok(()) => (failures, passed) = (0, true),
                Err(e) => {
                    failures += 1;
                    // The server takes a moment to answer after it starts,
                    // and Keeper may still be electing: quiet at first.
                    if failures == 10 || failures.is_multiple_of(60) {
                        error!(error = %format!("{e:#}"), "the pass over users and roles keeps failing");
                    }
                }
            }
            // Quick until the first pass, which is the one that moves what
            // the standalone server had. After it a failure is Keeper being
            // away, and every query then costs the server's log three errors.
            tokio::time::sleep(Duration::from_secs(if passed { 15 } else { 2 })).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "0b1c5b0e-6d3f-4b47-9f0b-2f7c0d1e8a55";
    const OTHER: &str = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d";

    fn hex(text: &str) -> String {
        text.bytes().map(|b| format!("{b:02X}")).collect()
    }

    #[test]
    fn keeper_comes_before_the_directory_on_the_volume() {
        let xml = render_user_directories();
        let at = |needle: &str| xml.find(needle).unwrap_or_else(|| panic!("{needle} missing"));
        assert!(at("<users_xml>") < at("<replicated>"));
        assert!(at("<replicated>") < at("<local_directory>"));
        assert!(xml.contains("<zookeeper_path>/clickhouse/access</zookeeper_path>"));
        assert!(xml.contains("replace=\"replace\""));
    }

    #[test]
    fn what_points_is_moved_before_what_it_points_at_one_statement_a_kind() {
        let answer = format!(
            "SETTINGS PROFILE\t{}\t\t\nROLE\t{}\t\t\nROLE\t{}\t\t\nUSER\t{}\t\t\nROW POLICY\t{}\t{}\t{}\n",
            hex("limits"),
            hex("reader"),
            hex("senior"),
            hex("o`brien"),
            hex("own rows"),
            hex("app"),
            hex("events"),
        );
        assert_eq!(
            moves(&answer).unwrap(),
            [
                "MOVE ROW POLICY `own rows` ON `app`.`events` TO replicated",
                "MOVE USER `o\\`brien` TO replicated",
                "MOVE ROLE `reader`, `senior` TO replicated",
                "MOVE SETTINGS PROFILE `limits` TO replicated",
            ]
        );
        assert!(moves("").unwrap().is_empty());
        // One entity that cannot be read stops every move.
        assert!(moves(&format!("ROLE\t{}\t\t\nUSER\tnot-hex\t\t\n", hex("reader"))).is_err());
    }

    #[test]
    fn what_keeper_holds_is_read_by_id() {
        let definition = "ATTACH USER app IDENTIFIED WITH sha256_hash BY 'AB';\nATTACH GRANT SELECT ON app.* TO app;\n";
        let answer = format!("{ID}\t{}\nnot-an-id\t{}\n", hex(definition), hex("x"));
        assert_eq!(entities(&answer), BTreeMap::from([(ID.to_string(), definition.to_string())]));
    }

    #[test]
    fn the_copy_follows_keeper_and_goes_back_once() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let both = BTreeMap::from([(ID.to_string(), "one".to_string()), (OTHER.to_string(), "two".to_string())]);
        assert_eq!(save_copy(data, &both).unwrap(), 2);
        assert_eq!(save_copy(data, &both).unwrap(), 0);
        // One is dropped in the cluster, the other changes its password.
        let one = BTreeMap::from([(ID.to_string(), "one, changed".to_string())]);
        assert_eq!(save_copy(data, &one).unwrap(), 2);
        assert_eq!(ids_in(&data.join(COPY_DIR)), BTreeSet::from([ID.to_string()]));

        assert_eq!(restore_offline(data).unwrap(), 1);
        let local = data.join(LOCAL_DIR);
        assert_eq!(std::fs::read_to_string(entity_file(&local, ID)).unwrap(), "one, changed");
        assert!(local.join(REBUILD_MARK).exists());
        assert!(!data.join(COPY_DIR).exists());
        // A later start has nothing to put back.
        assert_eq!(restore_offline(data).unwrap(), 0);
    }

    #[test]
    fn only_a_server_from_23_8_has_the_statement() {
        assert!(moved_by_statement(Some((23, 8))));
        assert!(moved_by_statement(Some((26, 11))));
        assert!(moved_by_statement(None));
        assert!(!moved_by_statement(Some((23, 7))));
        assert!(!moved_by_statement(Some((23, 3))));
    }

    #[test]
    fn an_entity_for_keeper_is_its_kind_node_its_id_and_its_name() {
        let answer = format!("U\t{ID}\t{}\nP\t{OTHER}\t{}\n", hex("ana lyst"), hex("p ON app.t"));
        assert_eq!(
            local_by_id(&answer).unwrap(),
            vec![
                ("/clickhouse/access/U".to_string(), ID.to_string(), "ana lyst".to_string()),
                ("/clickhouse/access/P".to_string(), OTHER.to_string(), "p ON app.t".to_string()),
            ]
        );
        assert!(local_by_id("").unwrap().is_empty());
        // A kind Keeper has no node for, an id that is not one, a name that is not hex.
        assert!(local_by_id(&format!("X\t{ID}\t{}\n", hex("a"))).is_err());
        assert!(local_by_id(&format!("U\tnot-an-id\t{}\n", hex("a"))).is_err());
        assert!(local_by_id(&format!("U\t{ID}\tzz\n")).is_err());
    }

    #[test]
    fn what_was_written_to_keeper_by_hand_leaves_the_directory_at_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let local = data.join(LOCAL_DIR);
        std::fs::create_dir_all(&local).unwrap();
        std::fs::write(entity_file(&local, ID), "moved").unwrap();
        std::fs::write(entity_file(&local, OTHER), "kept: Keeper had another of its name").unwrap();
        // No list: nothing was moved by hand.
        assert_eq!(drop_moved(data).unwrap(), 0);
        assert!(!local.join(REBUILD_MARK).exists());

        std::fs::write(data.join(MOVED_LIST), ID).unwrap();
        assert_eq!(drop_moved(data).unwrap(), 1);
        assert_eq!(ids_in(&local), BTreeSet::from([OTHER.to_string()]));
        assert!(local.join(REBUILD_MARK).exists());
        assert!(!data.join(MOVED_LIST).exists());
        assert_eq!(drop_moved(data).unwrap(), 0);
    }

    #[test]
    fn with_replication_off_what_was_listed_stays_in_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let local = data.join(LOCAL_DIR);
        std::fs::create_dir_all(&local).unwrap();
        std::fs::write(entity_file(&local, ID), "listed").unwrap();
        std::fs::write(data.join(MOVED_LIST), ID).unwrap();
        forget_moved(data).unwrap();
        forget_moved(data).unwrap();
        assert_eq!(drop_moved(data).unwrap(), 0);
        assert_eq!(ids_in(&local), BTreeSet::from([ID.to_string()]));
    }

    #[test]
    fn an_entity_the_directory_already_has_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::create_dir_all(data.join(LOCAL_DIR)).unwrap();
        std::fs::write(entity_file(&data.join(LOCAL_DIR), ID), "local").unwrap();
        save_copy(data, &BTreeMap::from([(ID.to_string(), "from keeper".to_string())])).unwrap();
        assert_eq!(restore_offline(data).unwrap(), 0);
        assert_eq!(std::fs::read_to_string(entity_file(&data.join(LOCAL_DIR), ID)).unwrap(), "local");
        assert!(!data.join(LOCAL_DIR).join(REBUILD_MARK).exists());
    }
}
