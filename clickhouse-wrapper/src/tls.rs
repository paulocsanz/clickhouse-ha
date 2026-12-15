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
//!
//! In a cluster there is one CA, the first replica's: the one its volume
//! already had as a standalone server, so turning a server into a cluster
//! changes nothing for a client that trusts it. That replica signs for the
//! others (`Signer`, served on the health port). Each of the others makes its
//! own key, sends a signing request and keeps the answer on its volume
//! (`ensure_member`). The CA key never leaves the first replica.
//!
//! A replica that cannot reach the first one does not wait for it: it starts
//! with the certificate it has, one from a CA of its own on a first boot,
//! and keeps asking (`keep_asking`). The server reads a replaced certificate
//! on its own within seconds, without a restart (seen on 26.8).

use crate::config::{is_hostname, TlsConfig};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

pub const TLS_DIR: &str = "railway-tls";
const CA_DAYS: u32 = 3650;
const RENEW_BEFORE_SECS: u64 = 30 * 24 * 60 * 60;
const SERVER_USER: &str = "clickhouse";
/// The cluster's CA as a replica other than the first keeps it.
const CLUSTER_CA: &str = "cluster-ca.crt";
pub const SIGN_PATH: &str = "/tls/sign";
const MAX_CSR_BYTES: usize = 16 * 1024;
const MAX_HOSTNAMES: usize = 32;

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
    /// Signed by the cluster's CA rather than by this volume's own.
    #[serde(default)]
    cluster: bool,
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
            cluster: false,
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

/// The whole request configuration of the CA. Not `-addext` on top of the
/// system's: OpenSSL 1.1.1 (the images before 25) then writes the basic
/// constraints twice, once from each, and nothing verifies against a CA
/// that repeats an extension.
const CA_REQUEST: &str = "[req]\n\
     distinguished_name = name\n\
     x509_extensions = ca\n\
     prompt = no\n\
     [name]\n\
     CN = Railway ClickHouse CA\n\
     [ca]\n\
     basicConstraints = critical,CA:TRUE\n\
     keyUsage = critical,keyCertSign,cRLSign\n\
     subjectKeyIdentifier = hash\n";

fn generate_ca(ca: &Path, ca_key: &Path) -> Result<()> {
    let request = ca.with_extension("cnf");
    std::fs::write(&request, CA_REQUEST).with_context(|| format!("failed to write {}", request.display()))?;
    let made = openssl(&[
        "req",
        "-x509",
        "-config",
        &request.to_string_lossy(),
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
    ]);
    let _ = std::fs::remove_file(&request);
    made?;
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
    new_key_and_request(&key_tmp, &csr, common_name)?;
    sign_request(&csr, &ext, &files.ca, ca_key, &cert_tmp, tls.cert_days)?;
    std::fs::set_permissions(&key_tmp, std::fs::Permissions::from_mode(0o600))
        .context("failed to restrict the server key")?;
    std::fs::rename(&key_tmp, &files.key).context("failed to install the server key")?;
    std::fs::rename(&cert_tmp, &files.cert).context("failed to install the server certificate")?;
    let _ = std::fs::remove_file(&csr);
    let _ = std::fs::remove_file(&ext);
    Ok(())
}

/// A new private key and a signing request for it.
fn new_key_and_request(key: &Path, csr: &Path, common_name: &str) -> Result<()> {
    openssl(&[
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &key.to_string_lossy(),
        "-out",
        &csr.to_string_lossy(),
        "-subj",
        &format!("/CN={common_name}"),
    ])
    .map(drop)
}

/// A certificate for the request, signed by the CA. Only the public key is
/// taken from the request: what the certificate may do is in `ext`.
fn sign_request(
    csr: &Path,
    ext: &Path,
    ca: &Path,
    ca_key: &Path,
    out: &Path,
    days: u32,
) -> Result<()> {
    openssl(&[
        "x509",
        "-req",
        "-in",
        &csr.to_string_lossy(),
        "-CA",
        &ca.to_string_lossy(),
        "-CAkey",
        &ca_key.to_string_lossy(),
        "-CAcreateserial",
        "-out",
        &out.to_string_lossy(),
        "-days",
        &days.to_string(),
        "-extfile",
        &ext.to_string_lossy(),
    ])
    .map(drop)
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

/// What `openssl <args>` printed.
fn openssl(args: &[&str]) -> Result<Vec<u8>> {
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
    Ok(output.stdout)
}

/// What a replica shows the first one to have a certificate signed: a digest
/// of the secret only the replicas of one cluster hold. The secret itself is
/// never sent to the health port, and it reaches `openssl` on its input, not
/// on its command line.
pub fn signing_token(cluster_secret: &str) -> Result<String> {
    digest_for("railway-clickhouse-ca", cluster_secret)
}

/// What the replicas of one cluster show each other when one runs a query on
/// the others (`clusterAllReplicas`): a digest of the same secret, under a
/// purpose of its own, so that neither it nor the signing token gives the
/// other, or the secret, away.
pub fn query_secret(cluster_secret: &str) -> Result<String> {
    digest_for("railway-clickhouse-cluster", cluster_secret)
}

/// The SHA-256 of `<purpose>:<secret>`, in hex.
fn digest_for(purpose: &str, cluster_secret: &str) -> Result<String> {
    let mut child = Command::new("openssl")
        .args(["dgst", "-sha256", "-r"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .context("failed to run openssl")?;
    child
        .stdin
        .take()
        .context("openssl took no input")?
        .write_all(format!("{purpose}:{cluster_secret}").as_bytes())
        .context("failed to write to openssl")?;
    let output = child.wait_with_output().context("openssl did not finish")?;
    let digest = String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_string();
    if !output.status.success() || digest.len() != 64 {
        bail!("openssl dgst failed");
    }
    Ok(digest)
}

/// A request to sign, as one replica sends it to the first.
#[derive(Debug, Serialize, Deserialize)]
pub struct SignRequest {
    /// PEM. Only its public key is used.
    pub csr: String,
    /// What the certificate is for; loopback is always added.
    pub hostnames: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Signed {
    pub certificate: String,
    pub ca: String,
    pub days: u32,
}

/// Why a request was not signed: the caller's doing, or this node's.
#[derive(Debug)]
pub enum SignError {
    Refused(&'static str),
    Failed(anyhow::Error),
}

/// The first replica of a cluster, as the others see it: it signs their
/// certificates with the CA on its volume.
pub struct Signer {
    dir: PathBuf,
    cert_days: u32,
    token: String,
    /// `openssl` keeps the next serial number in a file next to the CA.
    one_at_a_time: Mutex<()>,
    requests: AtomicU64,
}

impl Signer {
    pub fn new(data_dir: &Path, cert_days: u32, token: String) -> Self {
        Self {
            dir: data_dir.join(TLS_DIR),
            cert_days,
            token,
            one_at_a_time: Mutex::new(()),
            requests: AtomicU64::new(0),
        }
    }

    /// Whether an `Authorization` header carries this cluster's token.
    pub fn authorized(&self, header: Option<&str>) -> bool {
        header
            .and_then(|value| value.strip_prefix("Bearer "))
            .is_some_and(|shown| same(shown.as_bytes(), self.token.as_bytes()))
    }

    pub fn sign(&self, request: &SignRequest) -> std::result::Result<Signed, SignError> {
        check_request(request).map_err(SignError::Refused)?;
        let _guard = self.one_at_a_time.lock().unwrap_or_else(|e| e.into_inner());
        let n = self.requests.fetch_add(1, Ordering::Relaxed);
        let scratch = |ext: &str| self.dir.join(format!("sign-{n}.{ext}"));
        let (csr, ext, out) = (scratch("csr"), scratch("ext"), scratch("crt"));
        let files = TlsFiles::in_dir(&self.dir);
        let signed = (|| {
            std::fs::write(&csr, &request.csr).context("failed to write the request")?;
            std::fs::write(&ext, extensions(&request.hostnames))
                .context("failed to write the extension file")?;
            sign_request(&csr, &ext, &files.ca, &self.dir.join("ca.key"), &out, self.cert_days)?;
            Ok(Signed {
                certificate: std::fs::read_to_string(&out)
                    .context("failed to read the signed certificate")?,
                ca: std::fs::read_to_string(&files.ca).context("failed to read the CA")?,
                days: self.cert_days,
            })
        })();
        for path in [&csr, &ext, &out] {
            let _ = std::fs::remove_file(path);
        }
        if signed.is_ok() {
            info!(hostnames = ?request.hostnames, "signed a replica's certificate");
        }
        signed.map_err(SignError::Failed)
    }
}

/// Both end up in files `openssl` reads: a request that is one PEM block of
/// a sane size, and names that are hostnames.
fn check_request(request: &SignRequest) -> std::result::Result<(), &'static str> {
    let csr = request.csr.trim();
    if csr.len() > MAX_CSR_BYTES
        || !csr.starts_with("-----BEGIN CERTIFICATE REQUEST-----")
        || !csr.ends_with("-----END CERTIFICATE REQUEST-----")
        || csr.matches("-----BEGIN").count() != 1
    {
        return Err("csr must be one PEM certificate request");
    }
    if request.hostnames.is_empty()
        || request.hostnames.len() > MAX_HOSTNAMES
        || !request.hostnames.iter().all(|h| is_hostname(h))
    {
        return Err("hostnames must be a short list of hostnames");
    }
    Ok(())
}

/// Equal, in time that depends on the lengths alone.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |diff, (x, y)| diff | (x ^ y)) == 0
}

/// Where a replica other than the first has its certificate signed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterCa {
    /// The first replica, on the private network.
    pub host: String,
    pub port: u16,
    pub token: String,
}

/// `ensure` for a replica other than the first: its certificate comes from
/// the cluster's CA. The second value is false while it does not: the first
/// replica did not answer, and the certificate in use is the one the volume
/// had, from its own CA on a first boot.
pub async fn ensure_member(
    data_dir: &Path,
    tls: &TlsConfig,
    cluster: &ClusterCa,
) -> Result<(TlsFiles, bool)> {
    let dir = data_dir.join(TLS_DIR);
    std::fs::create_dir_all(&dir).with_context(|| format!("failed to create {}", dir.display()))?;
    let signed = member_files(&dir);
    let issued = read_issued(&dir.join("issued.json"));
    let from_cluster = issued.as_ref().is_some_and(|i| i.cluster)
        && [&signed.ca, &signed.cert, &signed.key].iter().all(|f| f.exists());
    if from_cluster && !needs_reissue(issued.as_ref(), &tls.hostnames, unix_now()) {
        hand_to_server_user(&dir, &[&signed.ca, &signed.cert, &signed.key])?;
        return Ok((signed, true));
    }
    match request_certificate(&dir, tls, cluster).await {
        Ok(()) => Ok((signed, true)),
        Err(e) => {
            warn!(
                error = %format!("{e:#}"), host = %cluster.host,
                "no certificate from the cluster's CA yet, starting with the one on the volume"
            );
            // One the cluster signed stays, stale as it may be: going back to
            // this volume's own CA would break every client that trusts the
            // cluster's.
            if from_cluster {
                Ok((signed, false))
            } else {
                Ok((ensure(data_dir, tls)?, false))
            }
        }
    }
}

/// Ask the first replica until it signs. The server picks the new files up
/// by itself; `installed` is told where the CA now is.
pub async fn keep_asking(
    data_dir: PathBuf,
    tls: TlsConfig,
    cluster: ClusterCa,
    installed: impl FnOnce(&TlsFiles),
) {
    let dir = data_dir.join(TLS_DIR);
    let mut wait = Duration::from_secs(5);
    loop {
        tokio::time::sleep(wait).await;
        if request_certificate(&dir, &tls, &cluster).await.is_ok() {
            installed(&member_files(&dir));
            return;
        }
        wait = (wait * 2).min(Duration::from_secs(60));
    }
}

fn member_files(dir: &Path) -> TlsFiles {
    TlsFiles {
        ca: dir.join(CLUSTER_CA),
        ..TlsFiles::in_dir(dir)
    }
}

/// A new key, signed by the first replica, installed in place of the pair
/// on the volume.
async fn request_certificate(dir: &Path, tls: &TlsConfig, cluster: &ClusterCa) -> Result<()> {
    let key_tmp = dir.join("member.key.tmp");
    let cert_tmp = dir.join("member.crt.tmp");
    let ca_tmp = dir.join("member.ca.tmp");
    let csr = dir.join("member.csr");
    let common_name = tls.hostnames.first().map_or("localhost", String::as_str);
    new_key_and_request(&key_tmp, &csr, common_name)?;
    let request = SignRequest {
        csr: std::fs::read_to_string(&csr).context("failed to read the request")?,
        hostnames: tls.hostnames.clone(),
    };
    let _ = std::fs::remove_file(&csr);

    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .context("failed to build the HTTP client")?
        .post(format!("http://{}:{}{SIGN_PATH}", cluster.host, cluster.port))
        .bearer_auth(&cluster.token)
        .body(serde_json::to_vec(&request)?)
        .send()
        .await
        .context("the first replica did not answer")?;
    if !response.status().is_success() {
        bail!("the first replica answered {}", response.status());
    }
    let body = response.bytes().await.context("the answer was cut short")?;
    let signed: Signed = serde_json::from_slice(&body).context("the answer is not a certificate")?;

    // Checked before anything is replaced: a pair that does not match would
    // keep the server from starting.
    std::fs::write(&cert_tmp, &signed.certificate).context("failed to write the certificate")?;
    std::fs::write(&ca_tmp, &signed.ca).context("failed to write the CA")?;
    openssl(&["verify", "-CAfile", &ca_tmp.to_string_lossy(), &cert_tmp.to_string_lossy()])?;
    let of_cert = openssl(&["x509", "-in", &cert_tmp.to_string_lossy(), "-noout", "-pubkey"])?;
    let of_key = openssl(&["pkey", "-in", &key_tmp.to_string_lossy(), "-pubout"])?;
    if of_cert != of_key {
        bail!("the signed certificate is for another key");
    }

    let files = member_files(dir);
    std::fs::set_permissions(&key_tmp, std::fs::Permissions::from_mode(0o600))
        .context("failed to restrict the server key")?;
    hand_to_server_user(dir, &[&key_tmp, &cert_tmp, &ca_tmp])?;
    // No record while the files are replaced: a boot that finds them half
    // replaced issues again instead of serving a key with another's certificate.
    let _ = std::fs::remove_file(dir.join("issued.json"));
    std::fs::rename(&ca_tmp, &files.ca).context("failed to install the CA")?;
    std::fs::rename(&key_tmp, &files.key).context("failed to install the server key")?;
    std::fs::rename(&cert_tmp, &files.cert).context("failed to install the server certificate")?;
    let record = Issued {
        hostnames: tls.hostnames.clone(),
        not_after_unix: unix_now() + u64::from(signed.days) * 24 * 60 * 60,
        cluster: true,
    };
    std::fs::write(dir.join("issued.json"), serde_json::to_vec(&record)?)
        .context("failed to record the issued certificate")?;
    info!(hostnames = ?tls.hostnames, days = signed.days, "installed a certificate from the cluster's CA");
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
            cluster: false,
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

    fn request(csr: &str, hostnames: &[&str]) -> SignRequest {
        SignRequest {
            csr: csr.to_string(),
            hostnames: hostnames.iter().map(|h| h.to_string()).collect(),
        }
    }

    #[test]
    fn a_volume_from_before_the_cluster_ca_reads_as_signed_by_its_own() {
        let old: Issued =
            serde_json::from_str(r#"{"hostnames":["localhost"],"not_after_unix":5}"#).unwrap();
        assert!(!old.cluster);
    }

    #[test]
    fn the_signing_token_and_the_query_secret_are_digests_of_their_own() {
        // The token is what clusters already running show their first
        // replica: it must not change.
        assert_eq!(
            signing_token("s").unwrap(),
            "205378f3d6092955b16b8fd9c80bd53cfa880a2dbe6c6543976e7cec77588f51"
        );
        assert_eq!(
            query_secret("s").unwrap(),
            "d293003c6c3ea265641559c91d731c691c05a7b98988cbecdf5df7d656ade5e2"
        );
    }

    #[test]
    fn only_the_cluster_token_as_a_bearer_is_authorized() {
        let signer = Signer::new(Path::new("/nowhere"), 820, "a".repeat(64));
        assert!(signer.authorized(Some(&format!("Bearer {}", "a".repeat(64)))));
        assert!(!signer.authorized(None));
        assert!(!signer.authorized(Some("")));
        assert!(!signer.authorized(Some(&"a".repeat(64))));
        assert!(!signer.authorized(Some(&format!("Bearer {}", "a".repeat(63)))));
        assert!(!signer.authorized(Some(&format!("Bearer {}b", "a".repeat(63)))));
        assert!(!signer.authorized(Some(&format!("Basic {}", "a".repeat(64)))));
    }

    #[test]
    fn a_request_is_one_certificate_request_for_a_few_hostnames() {
        let csr = "-----BEGIN CERTIFICATE REQUEST-----\nMIIB\n-----END CERTIFICATE REQUEST-----\n";
        assert!(check_request(&request(csr, &["a.railway.internal", "localhost"])).is_ok());

        assert!(check_request(&request("not a request", &["localhost"])).is_err());
        assert!(check_request(&request(&format!("{csr}{csr}"), &["localhost"])).is_err());
        let key = "-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----";
        assert!(check_request(&request(key, &["localhost"])).is_err());
        let huge = format!(
            "-----BEGIN CERTIFICATE REQUEST-----\n{}\n-----END CERTIFICATE REQUEST-----",
            "A".repeat(MAX_CSR_BYTES)
        );
        assert!(check_request(&request(&huge, &["localhost"])).is_err());

        assert!(check_request(&request(csr, &[])).is_err());
        assert!(check_request(&request(csr, &["a,IP:10.0.0.1"])).is_err());
        assert!(check_request(&request(csr, &["a\nbasicConstraints=CA:TRUE"])).is_err());
        assert!(check_request(&request(csr, &["h"; MAX_HOSTNAMES + 1])).is_err());
    }

    #[test]
    fn a_signing_refusal_comes_before_anything_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let signer = Signer::new(dir.path(), 820, "t".repeat(64));
        assert!(matches!(
            signer.sign(&request("nope", &["localhost"])),
            Err(SignError::Refused(_))
        ));
        assert!(!dir.path().join(TLS_DIR).exists());
    }

    #[test]
    fn a_member_serves_its_own_key_and_certificate_next_to_the_cluster_ca() {
        let files = member_files(Path::new("/v/railway-tls"));
        assert_eq!(files.ca, Path::new("/v/railway-tls/cluster-ca.crt"));
        assert_eq!(files.cert, Path::new("/v/railway-tls/server.crt"));
        assert_eq!(files.key, Path::new("/v/railway-tls/server.key"));
    }
}
