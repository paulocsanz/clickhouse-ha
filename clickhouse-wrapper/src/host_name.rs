//! The name a server before 25.10 takes for its own.
//!
//! A replicated database records in Keeper which host registered each replica:
//! `<the server's own name>:<native port>:<database UUID>`. A server that
//! finds another host's name under its own replica refuses the database
//! ("Replica ... already exists") and leaves it read-only: no `CREATE`,
//! `ALTER` or `DROP` in it, on that replica, until the name matches again.
//! The server's own name is the canonical name of the container's hostname,
//! and on the platform the hostname is the container id: every deploy is
//! another host.
//!
//! From 25.10 the server records `interserver_http_host` instead of the
//! hostname. Before that, only 25.8 accepts a replica whose database UUID is
//! its own; 25.9 ended without that change and refuses it like the releases
//! before 25.8.
//!
//! So, before 25.10, the wrapper makes the canonical name the one thing that
//! does not change between deploys: the name the other replicas reach this
//! one at. One line at the top of `/etc/hosts`: the address the hostname
//! already resolves to, that name, then the hostname. The database's own
//! cluster then also lists the replicas by a name the others resolve, as it
//! does from 25.10.

use crate::config::is_hostname;
use anyhow::{Context, Result};
use tracing::info;

const HOSTS: &str = "/etc/hosts";

/// The first release that records `interserver_http_host` for a replica, not
/// the name the server takes for its own.
const FIRST_RELEASE_THAT_RECORDS_THE_INTERSERVER_HOST: (u32, u32) = (25, 10);

/// Whether the server records a replica under the name it takes for its own.
/// A release that cannot be read is taken for a current one.
pub fn is_recorded(release: Option<(u32, u32)>) -> bool {
    release.is_some_and(|release| release < FIRST_RELEASE_THAT_RECORDS_THE_INTERSERVER_HOST)
}

/// The fields of a hosts line, without its comment.
fn fields(line: &str) -> Vec<&str> {
    line.split('#').next().unwrap_or_default().split_whitespace().collect()
}

/// `hosts` with `canonical` as the canonical name of `hostname`, or `None`
/// when it already is.
pub fn with_canonical_name(hosts: &str, hostname: &str, canonical: &str) -> Option<String> {
    if hostname.is_empty() || hostname == canonical {
        return None;
    }
    let own = hosts
        .lines()
        .map(fields)
        .find(|fields| fields.iter().skip(1).any(|name| *name == hostname));
    let address = match own {
        Some(fields) if fields.get(1) == Some(&canonical) => return None,
        Some(fields) => fields[0],
        // A hostname no line resolves: the server would fall back to the
        // bare hostname.
        None => "127.0.0.1",
    };
    Some(format!("{address}\t{canonical} {hostname}\n{hosts}"))
}

/// Make `canonical` the name the server takes for its own.
pub fn ensure(canonical: &str) -> Result<()> {
    if !is_hostname(canonical) {
        anyhow::bail!("{canonical:?} is not a hostname");
    }
    let hostname = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .context("failed to read the container's hostname")?;
    let hosts = std::fs::read_to_string(HOSTS).unwrap_or_default();
    if let Some(rewritten) = with_canonical_name(&hosts, hostname.trim(), canonical) {
        // Written in place: the file is a mount of its own, and cannot be
        // replaced by a rename.
        std::fs::write(HOSTS, rewritten).with_context(|| format!("failed to write {HOSTS}"))?;
        info!(name = canonical, "the server's own name is the one the other replicas reach it at");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLATFORM: &str = "127.0.0.1\tlocalhost\n10.250.11.7\t6e1530fb323c 8c7c0297\nfd12::7\t6e1530fb323c 8c7c0297\n";

    #[test]
    fn the_name_goes_first_on_a_line_of_its_own() {
        let hosts = with_canonical_name(PLATFORM, "6e1530fb323c", "clickhouse.railway.internal").unwrap();
        assert_eq!(
            hosts,
            format!("10.250.11.7\tclickhouse.railway.internal 6e1530fb323c\n{PLATFORM}")
        );
        // The process restarted in the same container: nothing to add.
        assert_eq!(with_canonical_name(&hosts, "6e1530fb323c", "clickhouse.railway.internal"), None);
    }

    #[test]
    fn a_hostname_with_a_domain_keeps_its_address() {
        let docker = "127.0.0.1\tlocalhost\n172.18.0.5\tc-s1.net.invalid c-s1 # added by docker\n";
        assert_eq!(
            with_canonical_name(docker, "c-s1", "chw-s1").unwrap(),
            format!("172.18.0.5\tchw-s1 c-s1\n{docker}")
        );
    }

    #[test]
    fn a_hostname_no_line_resolves_gets_loopback() {
        assert_eq!(
            with_canonical_name("127.0.0.1 localhost\n", "abc", "db.internal").unwrap(),
            "127.0.0.1\tdb.internal abc\n127.0.0.1 localhost\n"
        );
    }

    #[test]
    fn the_name_is_recorded_before_25_10() {
        for release in [(23, 3), (24, 8), (25, 7), (25, 8), (25, 9)] {
            assert!(is_recorded(Some(release)), "{release:?}");
        }
        for release in [(25, 10), (25, 12), (26, 8)] {
            assert!(!is_recorded(Some(release)), "{release:?}");
        }
        assert!(!is_recorded(None));
    }

    #[test]
    fn nothing_is_written_when_the_hostname_is_the_name() {
        assert_eq!(with_canonical_name(PLATFORM, "db.internal", "db.internal"), None);
        assert_eq!(with_canonical_name(PLATFORM, "", "db.internal"), None);
    }
}
