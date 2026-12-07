//! The server configuration drop-in the wrapper owns.
//!
//! Written to `config.d/railway.xml` before the server starts; ClickHouse
//! merges it over the image's `config.xml`. It carries only what differs from
//! upstream:
//!
//! - **Logs go to the console, as JSON.** Upstream writes log files inside
//!   the container and prints nothing unless it has a terminal, so a platform
//!   that reads stdout/stderr shows an empty log. The files are removed (they
//!   would grow in the container filesystem) and the level drops from `trace`
//!   to `information`.
//! - **TLS listeners** on 8443 (HTTP) and 9440 (native), next to the plain
//!   ones, with the certificate tls.rs keeps on the volume.

use crate::config::Config;
use crate::tls::TlsFiles;
use anyhow::{Context, Result};
use std::path::Path;

pub const DROP_IN_NAME: &str = "railway.xml";
pub const HTTPS_PORT: u16 = 8443;
pub const NATIVE_TLS_PORT: u16 = 9440;

pub fn render(log_level: &str, tls: Option<&TlsFiles>) -> String {
    let mut xml = String::from("<clickhouse>\n");
    xml.push_str(&format!(
        "    <logger>\n\
         \x20       <level>{level}</level>\n\
         \x20       <console>1</console>\n\
         \x20       <log remove=\"remove\"/>\n\
         \x20       <errorlog remove=\"remove\"/>\n\
         \x20       <formatting>\n\
         \x20           <type>json</type>\n\
         \x20       </formatting>\n\
         \x20   </logger>\n",
        level = escape(log_level)
    ));
    if let Some(tls) = tls {
        xml.push_str(&format!(
            "    <https_port>{HTTPS_PORT}</https_port>\n\
             \x20   <tcp_port_secure>{NATIVE_TLS_PORT}</tcp_port_secure>\n\
             \x20   <openSSL>\n\
             \x20       <server>\n\
             \x20           <certificateFile>{cert}</certificateFile>\n\
             \x20           <privateKeyFile>{key}</privateKeyFile>\n\
             \x20           <verificationMode>none</verificationMode>\n\
             \x20           <disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols>\n\
             \x20           <preferServerCiphers>true</preferServerCiphers>\n\
             \x20       </server>\n\
             \x20   </openSSL>\n",
            cert = escape(&tls.cert.to_string_lossy()),
            key = escape(&tls.key.to_string_lossy()),
        ));
    }
    xml.push_str("</clickhouse>\n");
    xml
}

pub fn write(config: &Config, tls: Option<&TlsFiles>) -> Result<()> {
    write_to(&config.config_d, &render(&config.log_level, tls))
}

fn write_to(config_d: &Path, xml: &str) -> Result<()> {
    std::fs::create_dir_all(config_d)
        .with_context(|| format!("failed to create {}", config_d.display()))?;
    let path = config_d.join(DROP_IN_NAME);
    std::fs::write(&path, xml).with_context(|| format!("failed to write {}", path.display()))
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn without_tls_only_the_logger_is_configured() {
        let xml = render("information", None);
        assert!(xml.contains("<level>information</level>"));
        assert!(xml.contains("<console>1</console>"));
        assert!(xml.contains("<log remove=\"remove\"/>"));
        assert!(xml.contains("<type>json</type>"));
        assert!(!xml.contains("https_port"));
        assert!(!xml.contains("openSSL"));
    }

    #[test]
    fn with_tls_both_secure_listeners_point_at_the_certificate() {
        let files = TlsFiles {
            ca: PathBuf::from("/data/railway-tls/ca.crt"),
            cert: PathBuf::from("/data/railway-tls/server.crt"),
            key: PathBuf::from("/data/railway-tls/server.key"),
        };
        let xml = render("debug", Some(&files));
        assert!(xml.contains("<https_port>8443</https_port>"));
        assert!(xml.contains("<tcp_port_secure>9440</tcp_port_secure>"));
        assert!(xml.contains("<certificateFile>/data/railway-tls/server.crt</certificateFile>"));
        assert!(xml.contains("<privateKeyFile>/data/railway-tls/server.key</privateKeyFile>"));
    }

    #[test]
    fn the_drop_in_is_written_under_config_d() {
        let dir = tempfile::tempdir().unwrap();
        let config_d = dir.path().join("config.d");
        write_to(&config_d, "<clickhouse/>\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(config_d.join(DROP_IN_NAME)).unwrap(),
            "<clickhouse/>\n"
        );
    }
}
