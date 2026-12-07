//! Server certificate, kept on the volume.
//!
//! A private CA is generated once and stays for the life of the volume, so a
//! client that trusts `ca.crt` keeps working when the server certificate is
//! reissued. The server certificate is reissued when it is within 30 days of
//! expiry or when the service's hostnames change (a TCP proxy added later
//! brings a new domain).
//!
//! Generation shells out to `openssl`, which the upstream image ships (the
//! Dockerfile fails the build if it ever stops doing so).

use crate::config::TlsConfig;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::info;

pub const TLS_DIR: &str = "railway-tls";
const CA_DAYS: u32 = 3650;
const RENEW_BEFORE_SECS: u64 = 30 * 24 * 60 * 60;
const SERVER_USER: &str = "clickhouse";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsFiles {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// What the server certificate on the volume was issued for.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Issued {
    hostnames: Vec<String>,
    not_after_unix: u64,
}

impl TlsFiles {
    fn in_dir(dir: &Path) -> Self {
        Self {
            ca: dir.join("ca.crt"),
            cert: dir.join("server.crt"),
            key: dir.join("server.key"),
        }
    }
}

/// Make sure a valid server certificate for `tls.hostnames` is on the volume
/// and readable by the server user.
pub fn ensure(data_dir: &Path, tls: &TlsConfig) -> Result<TlsFiles> {
    let dir = data_dir.join(TLS_DIR);
    std::fs::create_dir_all(&dir).with_context(|| format!("failed to create {}", dir.display()))?;
    let files = TlsFiles::in_dir(&dir);
    let ca_key = dir.join("ca.key");
    let issued_path = dir.join("issued.json");

    if !files.ca.exists() || !ca_key.exists() {
        generate_ca(&files.ca, &ca_key)?;
        info!("generated the certificate authority");
    }

    let issued = read_issued(&issued_path);
    let now = unix_now();
    if !files.cert.exists()
        || !files.key.exists()
        || needs_reissue(issued.as_ref(), &tls.hostnames, now)
    {
        issue_server_certificate(&dir, &files, &ca_key, tls)?;
        let record = Issued {
            hostnames: tls.hostnames.clone(),
            not_after_unix: now + u64::from(tls.cert_days) * 24 * 60 * 60,
        };
        std::fs::write(&issued_path, serde_json::to_vec(&record)?)
            .context("failed to record the issued certificate")?;
        info!(hostnames = ?tls.hostnames, days = tls.cert_days, "issued the server certificate");
    }

    hand_to_server_user(&dir, &[&files.ca, &files.cert, &files.key])?;
    Ok(files)
}

fn needs_reissue(issued: Option<&Issued>, hostnames: &[String], now: u64) -> bool {
    match issued {
        None => true,
        Some(issued) => {
            issued.hostnames != hostnames || issued.not_after_unix < now + RENEW_BEFORE_SECS
        }
    }
}

fn read_issued(path: &Path) -> Option<Issued> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn generate_ca(ca: &Path, ca_key: &Path) -> Result<()> {
    openssl(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &ca_key.to_string_lossy(),
        "-out",
        &ca.to_string_lossy(),
        "-days",
        &CA_DAYS.to_string(),
        "-subj",
        "/CN=Railway ClickHouse CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ])?;
    std::fs::set_permissions(ca_key, std::fs::Permissions::from_mode(0o600))
        .context("failed to restrict the CA key")
}

fn issue_server_certificate(
    dir: &Path,
    files: &TlsFiles,
    ca_key: &Path,
    tls: &TlsConfig,
) -> Result<()> {
    // Written under temporary names and renamed, so a boot that dies half-way
    // leaves the previous pair in place.
    let key_tmp = dir.join("server.key.tmp");
    let cert_tmp = dir.join("server.crt.tmp");
    let csr = dir.join("server.csr");
    let ext = dir.join("server.ext");

    std::fs::write(&ext, extensions(&tls.hostnames)).context("failed to write the extension file")?;
    let common_name = tls.hostnames.first().map_or("localhost", String::as_str);
    openssl(&[
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &key_tmp.to_string_lossy(),
        "-out",
        &csr.to_string_lossy(),
        "-subj",
        &format!("/CN={common_name}"),
    ])?;
    openssl(&[
        "x509",
        "-req",
        "-in",
        &csr.to_string_lossy(),
        "-CA",
        &files.ca.to_string_lossy(),
        "-CAkey",
        &ca_key.to_string_lossy(),
        "-CAcreateserial",
        "-out",
        &cert_tmp.to_string_lossy(),
        "-days",
        &tls.cert_days.to_string(),
        "-extfile",
        &ext.to_string_lossy(),
    ])?;
    std::fs::set_permissions(&key_tmp, std::fs::Permissions::from_mode(0o600))
        .context("failed to restrict the server key")?;
    std::fs::rename(&key_tmp, &files.key).context("failed to install the server key")?;
    std::fs::rename(&cert_tmp, &files.cert).context("failed to install the server certificate")?;
    let _ = std::fs::remove_file(&csr);
    let _ = std::fs::remove_file(&ext);
    Ok(())
}

/// The x509v3 extension file for the server certificate.
fn extensions(hostnames: &[String]) -> String {
    let mut names: Vec<String> = hostnames.iter().map(|h| format!("DNS:{h}")).collect();
    names.push("IP:127.0.0.1".to_string());
    names.push("IP:::1".to_string());
    format!(
        "basicConstraints=CA:FALSE\n\
         keyUsage=critical,digitalSignature\n\
         extendedKeyUsage=serverAuth\n\
         subjectAltName={}\n",
        names.join(",")
    )
}

fn openssl(args: &[&str]) -> Result<()> {
    let output = Command::new("openssl")
        .args(args)
        .output()
        .context("failed to run openssl")?;
    if !output.status.success() {
        bail!(
            "openssl {} failed: {}",
            args.first().copied().unwrap_or_default(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

/// The server runs as `clickhouse`, the wrapper as root: the server must be
/// able to read its key. Skipped where the user does not exist (unit tests).
pub fn hand_to_server_user(dir: &Path, files: &[&PathBuf]) -> Result<()> {
    let Some(user) = nix::unistd::User::from_name(SERVER_USER).ok().flatten() else {
        return Ok(());
    };
    for path in std::iter::once(dir).chain(files.iter().map(|p| p.as_path())) {
        nix::unistd::chown(path, Some(user.uid), Some(user.gid))
            .with_context(|| format!("failed to chown {}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn issued(hostnames: &[&str], not_after_unix: u64) -> Issued {
        Issued {
            hostnames: hostnames.iter().map(|h| h.to_string()).collect(),
            not_after_unix,
        }
    }

    #[test]
    fn a_certificate_is_reissued_when_missing_near_expiry_or_for_other_hostnames() {
        let now = 1_000_000_000;
        let hosts = vec!["localhost".to_string()];
        let far = now + 400 * 24 * 60 * 60;

        assert!(needs_reissue(None, &hosts, now));
        assert!(!needs_reissue(Some(&issued(&["localhost"], far)), &hosts, now));
        assert!(needs_reissue(
            Some(&issued(&["localhost"], now + 29 * 24 * 60 * 60)),
            &hosts,
            now
        ));
        assert!(needs_reissue(
            Some(&issued(&["localhost", "proxy.rlwy.net"], far)),
            &hosts,
            now
        ));
    }

    #[test]
    fn extensions_list_every_hostname_and_loopback() {
        let ext = extensions(&["a.internal".to_string(), "localhost".to_string()]);
        assert!(ext.contains("subjectAltName=DNS:a.internal,DNS:localhost,IP:127.0.0.1,IP:::1\n"));
        assert!(ext.contains("basicConstraints=CA:FALSE"));
        assert!(ext.contains("extendedKeyUsage=serverAuth"));
    }
}
