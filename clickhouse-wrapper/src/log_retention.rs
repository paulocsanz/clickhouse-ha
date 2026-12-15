//! Retention for the server's own log tables (`system.*_log`).
//!
//! Upstream gives a retention to two of them (`processors_profile_log`, 30
//! days, and `asynchronous_insert_log`, 3) and keeps the others for the life
//! of the volume. The wrapper writes `config.d/defaults.xml` with a TTL of
//! `CLICKHOUSE_LOG_RETENTION_DAYS` days (7 when unset) for every log table
//! upstream's `config.xml` declares. `0` writes nothing: upstream's own
//! retention applies.
//!
//! - **No table is switched off.** Every table upstream writes is still
//!   written; only how long its rows stay changes.
//! - **Never longer than upstream's.** A table upstream already keeps for
//!   fewer days than the variable says keeps upstream's number.
//! - **Only the tables upstream declares.** A `<ttl>` for a table upstream
//!   ships commented out would switch that table on.
//! - **Not a table that declares its own `<engine>`.** The server refuses to
//!   start on an `<engine>` and a `<ttl>` for one table. Upstream has one such
//!   table, `opentelemetry_span_log`, which has no `event_date` either; it is
//!   written only when queries carry a trace context.
//! - **The operator's XML wins.** The file's name sorts before `extra.xml`,
//!   so `CLICKHOUSE_EXTRA_CONFIG_XML` merges after it. A table that XML names
//!   is left out of this file altogether: the operator's `<engine>` merged
//!   with a `<ttl>` from here is a configuration the server refuses to start
//!   on.
//! - **A changed retention starts a new table.** The server compares the
//!   table on disk with its configuration, renames one that differs to
//!   `<name>_0`, `_1`, ... and creates a new one. A renamed table keeps the
//!   retention it was created with; one from before this file existed keeps
//!   whatever upstream gave it.

use crate::server_config;
use anyhow::{bail, Context, Result};
use std::io::ErrorKind;
use std::path::Path;

/// Merges before the operator's `extra.xml` and the wrapper's `railway.xml`.
pub const DROP_IN_NAME: &str = "defaults.xml";
pub const DEFAULT_DAYS: u32 = 7;
pub const UPSTREAM_CONFIG: &str = "/etc/clickhouse-server/config.xml";

/// `CLICKHOUSE_LOG_RETENTION_DAYS`: `None` is `0`, upstream's own retention.
/// A value that is not a number of days stops the boot: guessing one would
/// delete rows the operator meant to keep.
pub fn days(raw: Option<&str>) -> Result<Option<u32>> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(Some(DEFAULT_DAYS)),
        Some(value) => match value.parse::<u32>() {
            Ok(0) => Ok(None),
            Ok(days) => Ok(Some(days)),
            Err(_) => bail!(
                "CLICKHOUSE_LOG_RETENTION_DAYS must be a whole number of days (0 keeps upstream's retention), not {value:?}"
            ),
        },
    }
}

/// A log table as a server configuration declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogTable {
    pub name: String,
    /// It carries an `<engine>`, which holds the whole table definition.
    pub own_engine: bool,
    /// The days of its own `<ttl>`, when it has one counted in days.
    pub ttl_days: Option<u32>,
}

/// The days in a TTL expression such as `event_date + INTERVAL 30 DAY DELETE`.
fn interval_days(ttl: &str) -> Option<u32> {
    let mut words = ttl.split_whitespace().skip_while(|w| !w.eq_ignore_ascii_case("INTERVAL"));
    let days = words.nth(1)?.parse().ok()?;
    words.next()?.eq_ignore_ascii_case("DAY").then_some(days)
}

/// The log tables a server configuration declares: the elements directly
/// under the root whose name ends in `_log`. Comments are skipped, so a table
/// shipped commented out is not one of them.
pub fn declared_log_tables(xml: &str) -> Vec<LogTable> {
    let mut tables: Vec<LogTable> = Vec::new();
    // The table whose children are being read, as an index into `tables`.
    let mut inside: Option<usize> = None;
    let mut depth = 0usize;
    let mut rest = xml;
    while let Some(start) = rest.find('<') {
        rest = &rest[start..];
        let closed_by = if rest.starts_with("<!--") {
            Some("-->")
        } else if rest.starts_with("<![CDATA[") {
            Some("]]>")
        } else if rest.starts_with("<?") {
            Some("?>")
        } else if rest.starts_with("<!") {
            Some(">")
        } else {
            None
        };
        if let Some(end) = closed_by {
            rest = rest.find(end).map_or("", |at| &rest[at + end.len()..]);
            continue;
        }
        let Some(end) = rest.find('>') else { break };
        let tag = &rest[1..end];
        if tag.starts_with('/') {
            depth = depth.saturating_sub(1);
            if depth == 1 {
                inside = None;
            }
        } else {
            let name = tag
                .split(|c: char| c.is_whitespace() || c == '/')
                .next()
                .unwrap_or_default();
            let opens = !tag.ends_with('/');
            if depth == 1 && name.ends_with("_log") {
                let at = tables.iter().position(|t| t.name == name).unwrap_or_else(|| {
                    tables.push(LogTable { name: name.to_string(), own_engine: false, ttl_days: None });
                    tables.len() - 1
                });
                inside = opens.then_some(at);
            } else if let (2, Some(at)) = (depth, inside) {
                match name {
                    "engine" => tables[at].own_engine = true,
                    "ttl" => {
                        let text = &rest[end + 1..];
                        tables[at].ttl_days = interval_days(&text[..text.find('<').unwrap_or(text.len())]);
                    }
                    _ => {}
                }
            }
            if opens {
                depth += 1;
            }
        }
        rest = &rest[end + 1..];
    }
    tables
}

pub fn render(tables: &[(String, u32)]) -> String {
    let mut xml = String::from("<clickhouse>\n");
    for (table, days) in tables {
        xml.push_str(&format!(
            "    <{table}>\n\
             \x20       <ttl>event_date + INTERVAL {days} DAY DELETE</ttl>\n\
             \x20   </{table}>\n"
        ));
    }
    xml.push_str("</clickhouse>\n");
    xml
}

/// The retention the server gives a table when upstream's file is silent
/// about it. Up to 26.9 the file spells these out; from 26.10 it carries them
/// as comments and the server has them built in, where the wrapper cannot
/// read them.
const BUILT_IN_DAYS: &[(&str, u32)] = &[
    ("asynchronous_insert_log", 3),
    ("processors_profile_log", 30),
    ("aggregated_zookeeper_log", 30),
    ("blob_storage_log", 30),
    ("zookeeper_connection_log", 30),
];

fn built_in_days(table: &str) -> Option<u32> {
    BUILT_IN_DAYS.iter().find(|(name, _)| *name == table).map(|(_, days)| *days)
}

/// The tables the drop-in covers, each with its days: upstream's, less the
/// ones with an engine of their own and the ones the operator's XML names.
pub fn covered(upstream: &str, operator: Option<&str>, days: u32) -> Vec<(String, u32)> {
    let theirs = operator.map(declared_log_tables).unwrap_or_default();
    declared_log_tables(upstream)
        .into_iter()
        .filter(|table| !table.own_engine && !theirs.iter().any(|t| t.name == table.name))
        .map(|table| {
            let upstream = table.ttl_days.or_else(|| built_in_days(&table.name));
            (table.name, upstream.map_or(days, |upstream| upstream.min(days)))
        })
        .collect()
}

/// Write the drop-in, or remove the one a previous start wrote when the
/// retention is off (the container's filesystem outlives a restart of the
/// process).
pub fn write(config_d: &Path, days: Option<u32>, upstream: &Path, operator: Option<&str>) -> Result<()> {
    let tables = match days {
        Some(days) => {
            let xml = std::fs::read_to_string(upstream)
                .with_context(|| format!("failed to read {}", upstream.display()))?;
            let tables = covered(&xml, operator, days);
            if tables.is_empty() {
                tracing::warn!(
                    "no system log table found in {}: none of them gets a retention",
                    upstream.display()
                );
            }
            tables
        }
        None => Vec::new(),
    };
    if tables.is_empty() {
        match std::fs::remove_file(config_d.join(DROP_IN_NAME)) {
            Err(e) if e.kind() != ErrorKind::NotFound => {
                Err(e).with_context(|| format!("failed to remove {}", config_d.join(DROP_IN_NAME).display()))
            }
            _ => Ok(()),
        }
    } else {
        server_config::write_drop_in(config_d, DROP_IN_NAME, &render(&tables))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UPSTREAM: &str = "<?xml version=\"1.0\"?>\n\
        <!-- <clickhouse><ghost_log/></clickhouse> -->\n\
        <clickhouse>\n\
        \x20   <logger><level>trace</level><log>/var/log/clickhouse-server/clickhouse-server.log</log></logger>\n\
        \x20   <query_log>\n\
        \x20       <database>system</database>\n\
        \x20       <table>query_log</table>\n\
        \x20       <!-- <ttl>event_date + INTERVAL 30 DAY DELETE</ttl> -->\n\
        \x20   </query_log>\n\
        \x20   <trace_log><database>system</database><table>trace_log</table><ttl>event_date + INTERVAL 3 DAY</ttl></trace_log>\n\
        \x20   <!-- <session_log>\n\
        \x20       <database>system</database>\n\
        \x20   </session_log> -->\n\
        \x20   <empty_log/>\n\
        \x20   <processors_profile_log><ttl>event_date + INTERVAL 30 DAY DELETE</ttl></processors_profile_log>\n\
        \x20   <text_log replace=\"replace\"><level>trace</level></text_log>\n\
        \x20   <span_log>\n\
        \x20       <!-- <engine> is how this one is defined -->\n\
        \x20       <engine>engine MergeTree order by finish_date</engine>\n\
        \x20       <table>span_log</table>\n\
        \x20   </span_log>\n\
        \x20   <storage><nested_log><engine>x</engine></nested_log></storage>\n\
        </clickhouse>\n";

    fn names(tables: &[(String, u32)]) -> Vec<String> {
        tables.iter().map(|(table, _)| table.clone()).collect()
    }

    #[test]
    fn the_retention_is_seven_days_unless_set_and_zero_turns_it_off() {
        assert_eq!(days(None).unwrap(), Some(7));
        assert_eq!(days(Some("  ")).unwrap(), Some(7));
        assert_eq!(days(Some("30")).unwrap(), Some(30));
        assert_eq!(days(Some(" 1 ")).unwrap(), Some(1));
        assert_eq!(days(Some("0")).unwrap(), None);
    }

    #[test]
    fn a_retention_that_is_not_a_number_of_days_stops_the_boot() {
        for value in ["7d", "-1", "1.5", "week"] {
            let error = days(Some(value)).unwrap_err().to_string();
            assert!(error.contains("CLICKHOUSE_LOG_RETENTION_DAYS"), "{error}");
        }
    }

    #[test]
    fn only_the_log_tables_declared_under_the_root_are_found() {
        let names: Vec<String> = declared_log_tables(UPSTREAM).into_iter().map(|t| t.name).collect();
        assert_eq!(
            names,
            ["query_log", "trace_log", "empty_log", "processors_profile_log", "text_log", "span_log"]
        );
        assert!(declared_log_tables("").is_empty());
        assert!(declared_log_tables("<clickhouse><query_log").is_empty());
    }

    #[test]
    fn a_table_with_an_engine_of_its_own_gets_no_ttl() {
        let with_engine: Vec<String> = declared_log_tables(UPSTREAM)
            .into_iter()
            .filter(|t| t.own_engine)
            .map(|t| t.name)
            .collect();
        assert_eq!(with_engine, ["span_log"]);
        assert!(!names(&covered(UPSTREAM, None, 7)).contains(&"span_log".to_string()));
    }

    #[test]
    fn a_table_upstream_keeps_for_fewer_days_keeps_upstreams_number() {
        assert_eq!(interval_days("event_date + INTERVAL 30 DAY DELETE"), Some(30));
        assert_eq!(interval_days("event_date + interval 3 day"), Some(3));
        assert_eq!(interval_days("event_date + INTERVAL 2 WEEK"), None);
        assert_eq!(interval_days("event_date + toIntervalDay(3)"), None);
        // query_log's own TTL is commented out, trace_log's is 3 days and
        // processors_profile_log's 30.
        let days_of = |days| {
            covered(UPSTREAM, None, days)
                .into_iter()
                .filter(|(table, _)| table != "empty_log" && table != "text_log")
                .collect::<Vec<_>>()
        };
        let row = |query, trace, profile| {
            vec![
                ("query_log".to_string(), query),
                ("trace_log".to_string(), trace),
                ("processors_profile_log".to_string(), profile),
            ]
        };
        assert_eq!(days_of(7), row(7, 3, 7));
        assert_eq!(days_of(2), row(2, 2, 2));
        assert_eq!(days_of(90), row(90, 3, 30));
    }

    #[test]
    fn a_retention_built_into_the_server_counts_when_the_file_is_silent() {
        // 26.10 on: the file keeps the table and comments its retention out.
        let silent = "<clickhouse>\n\
            <asynchronous_insert_log>\n\
                <!-- <ttl>event_date + INTERVAL 3 DAY</ttl> -->\n\
            </asynchronous_insert_log>\n\
            <blob_storage_log></blob_storage_log>\n\
            <query_log></query_log>\n\
        </clickhouse>";
        let days_of = |days| covered(silent, None, days).into_iter().map(|(_, days)| days).collect::<Vec<_>>();
        assert_eq!(days_of(7), [3, 7, 7]);
        assert_eq!(days_of(90), [3, 30, 90]);
        assert_eq!(days_of(2), [2, 2, 2]);
    }

    #[test]
    fn no_table_upstream_writes_is_switched_off() {
        let xml = render(&covered(UPSTREAM, None, 7));
        assert!(!xml.contains("remove"));
        for table in ["query_log", "trace_log", "empty_log", "processors_profile_log", "text_log"] {
            assert!(xml.contains(&format!("<{table}>\n        <ttl>")), "{table}");
        }
    }

    #[test]
    fn a_table_the_operator_names_is_left_to_the_operator() {
        let operator = "<clickhouse>\n\
            <!-- <query_log> stays as it is -->\n\
            <trace_log remove=\"remove\"/>\n\
            <text_log><engine>ENGINE = MergeTree ORDER BY event_time</engine></text_log>\n\
            </clickhouse>";
        assert_eq!(
            names(&covered(UPSTREAM, Some(operator), 7)),
            ["query_log", "empty_log", "processors_profile_log"]
        );
        assert_eq!(
            names(&covered(UPSTREAM, None, 7)),
            ["query_log", "trace_log", "empty_log", "processors_profile_log", "text_log"]
        );
    }

    #[test]
    fn every_covered_table_gets_a_ttl_of_its_days() {
        let xml = render(&[("query_log".to_string(), 14), ("part_log".to_string(), 3)]);
        assert_eq!(
            xml,
            "<clickhouse>\n\
             \x20   <query_log>\n\
             \x20       <ttl>event_date + INTERVAL 14 DAY DELETE</ttl>\n\
             \x20   </query_log>\n\
             \x20   <part_log>\n\
             \x20       <ttl>event_date + INTERVAL 3 DAY DELETE</ttl>\n\
             \x20   </part_log>\n\
             </clickhouse>\n"
        );
    }

    #[test]
    fn the_drop_in_merges_before_the_operators_and_goes_away_with_the_retention() {
        assert!(DROP_IN_NAME < server_config::EXTRA_DROP_IN_NAME);
        let dir = tempfile::tempdir().unwrap();
        let config_d = dir.path().join("config.d");
        let upstream = dir.path().join("config.xml");
        std::fs::write(&upstream, UPSTREAM).unwrap();
        let drop_in = config_d.join(DROP_IN_NAME);

        write(&config_d, None, &upstream, None).unwrap();
        assert!(!drop_in.exists());

        write(&config_d, Some(7), &upstream, None).unwrap();
        let xml = std::fs::read_to_string(&drop_in).unwrap();
        assert_eq!(xml.matches("<ttl>event_date + INTERVAL 7 DAY DELETE</ttl>").count(), 4);
        assert_eq!(xml.matches("<ttl>event_date + INTERVAL 3 DAY DELETE</ttl>").count(), 1);

        write(&config_d, None, &upstream, None).unwrap();
        assert!(!drop_in.exists());

        assert!(write(&config_d, Some(7), &dir.path().join("missing.xml"), None).is_err());
    }
}
