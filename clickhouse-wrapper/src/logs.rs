//! Relays the server's console log to stdout in the shape the platform reads.
//!
//! ClickHouse writes its console log to stderr, and a platform that takes
//! stderr as "error" would paint every line red. With JSON formatting on
//! (server_config.rs) each line carries its own level under ClickHouse's
//! names (`Information`, `Warning`, ...); this turns it into a line with a
//! top-level `level` and `message`, on stdout. Lines that are not JSON (the
//! entrypoint's own messages, a crash dump) pass through unchanged.

use serde::Deserialize;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

#[derive(Deserialize)]
struct ServerLine {
    level: String,
    message: String,
    #[serde(default)]
    logger_name: String,
    #[serde(default)]
    query_id: String,
}

/// ClickHouse's level names mapped onto the four the platform colours.
fn level(clickhouse_level: &str) -> &'static str {
    match clickhouse_level.to_ascii_lowercase().as_str() {
        "fatal" | "critical" | "error" => "error",
        "warning" => "warn",
        "debug" | "trace" | "test" => "debug",
        _ => "info",
    }
}

/// One output line for one line the server wrote.
pub fn relay_line(line: &str) -> String {
    let Ok(parsed) = serde_json::from_str::<ServerLine>(line) else {
        return line.to_string();
    };
    let mut out = json!({
        "level": level(&parsed.level),
        "message": parsed.message,
    });
    if !parsed.logger_name.is_empty() {
        out["logger"] = json!(parsed.logger_name);
    }
    if !parsed.query_id.is_empty() {
        out["query_id"] = json!(parsed.query_id);
    }
    out.to_string()
}

/// Copy `stream` to stdout line by line until it closes.
pub async fn relay<R: AsyncRead + Unpin>(stream: R) {
    let mut lines = BufReader::new(stream).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        println!("{}", relay_line(&line));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_line_keeps_its_message_and_gets_a_platform_level() {
        let line = r#"{"date_time":"1.2","thread_id":"7","level":"Warning","query_id":"","logger_name":"Application","message":"low disk","source_file":"a.cpp","source_line":"1"}"#;
        let out: serde_json::Value = serde_json::from_str(&relay_line(line)).unwrap();
        assert_eq!(
            out,
            json!({ "level": "warn", "message": "low disk", "logger": "Application" })
        );
    }

    #[test]
    fn the_query_id_is_kept_when_present() {
        let line = r#"{"level":"Information","query_id":"abc","logger_name":"executeQuery","message":"done"}"#;
        let out: serde_json::Value = serde_json::from_str(&relay_line(line)).unwrap();
        assert_eq!(out["query_id"], "abc");
        assert_eq!(out["level"], "info");
    }

    #[test]
    fn levels_map_onto_error_warn_info_debug() {
        assert_eq!(level("Fatal"), "error");
        assert_eq!(level("Error"), "error");
        assert_eq!(level("Warning"), "warn");
        assert_eq!(level("Notice"), "info");
        assert_eq!(level("Information"), "info");
        assert_eq!(level("Trace"), "debug");
    }

    #[test]
    fn a_line_that_is_not_a_server_log_line_passes_through() {
        assert_eq!(relay_line("Processing configuration file"), "Processing configuration file");
        assert_eq!(relay_line(r#"{"other":1}"#), r#"{"other":1}"#);
    }
}
