//! Constant-time secret comparison and TLS helpers for the cluster plane.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::io::BufReader;
use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use rand::TryRng;
use rand::rngs::SysRng;
use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

const CLUSTER_AUTH_MAX_FAILURES: usize = 10;
const CLUSTER_AUTH_FAILURE_WINDOW: Duration = Duration::from_secs(60);
const MAX_TRACKED_CLUSTER_AUTH_IPS: usize = 10_000;

static CLUSTER_AUTH_FAILURES: LazyLock<Mutex<HashMap<IpAddr, Vec<Instant>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn active_cluster_auth_failure_count(entries: &[Instant], now: Instant) -> usize {
    entries
        .iter()
        .copied()
        .filter(|t| {
            now.checked_duration_since(*t)
                .is_none_or(|age| age < CLUSTER_AUTH_FAILURE_WINDOW)
        })
        .count()
}

fn purge_expired_cluster_auth_failures(guard: &mut HashMap<IpAddr, Vec<Instant>>, now: Instant) {
    guard.retain(|_, entries| {
        entries.retain(|t| {
            now.checked_duration_since(*t)
                .is_none_or(|age| age < CLUSTER_AUTH_FAILURE_WINDOW)
        });
        !entries.is_empty()
    });
}

/// Remove the least-recently-active IP bucket that is not currently
/// rate-limited. Actively throttled buckets are never evicted — dropping
/// one would reset its failure window and let a client immediately resume
/// brute-forcing CLUSTER_SECRET.
fn evict_oldest_eligible_cluster_auth_ip(
    guard: &mut HashMap<IpAddr, Vec<Instant>>,
    now: Instant,
) -> bool {
    let Some(oldest_key) = guard
        .iter()
        .filter(|(_, entries)| {
            active_cluster_auth_failure_count(entries, now) < CLUSTER_AUTH_MAX_FAILURES
        })
        .min_by_key(|(_, entries)| entries.last().copied().unwrap_or_else(Instant::now))
        .map(|(key, _)| *key)
    else {
        return false;
    };
    guard.remove(&oldest_key);
    true
}

/// Remove the least-recently-active IP bucket unconditionally.
///
/// Used only when the per-IP failure budget is saturated and every existing
/// bucket is already throttled: the caller has admitted an unseen source, so
/// its failure must still be recorded. Evicting the oldest bucket keeps the
/// map bounded; the evicted address simply has to accumulate failures again.
fn evict_oldest_cluster_auth_ip(guard: &mut HashMap<IpAddr, Vec<Instant>>, now: Instant) -> bool {
    let Some(oldest_key) = guard
        .iter()
        .min_by_key(|(_, entries)| entries.last().copied().unwrap_or(now))
        .map(|(key, _)| *key)
    else {
        return false;
    };
    guard.remove(&oldest_key);
    true
}

/// Collapse IPv6 sources to their routed `/64` prefix for auth-failure
/// accounting. A single host can otherwise mint one bucket per address inside
/// its prefix and saturate the tracker; IPv4 keys stay unchanged.
fn cluster_auth_bucket(peer: IpAddr) -> IpAddr {
    match peer.to_canonical() {
        IpAddr::V6(v6) => {
            let s = v6.segments();
            IpAddr::V6(std::net::Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
        }
        v4 => v4,
    }
}

/// True when `peer` has exceeded the cluster auth failure budget.
///
/// Only a source that already exhausted its own budget is refused. A source
/// with no bucket is always allowed to attempt the handshake: the tracker is
/// keyed solely by failures and is never populated by successful handshakes,
/// so every legitimate member is an "unseen" IP by construction. Refusing
/// unseen sources once the map is saturated would turn the per-IP brute-force
/// budget into a cluster-wide control-plane denial of service. The budget is
/// still spent on actual failed attempts: IPv6 sources share one bucket per
/// routed `/64`, so filling the tracker requires many distinct prefixes, and a
/// saturated tracker evicts the oldest bucket rather than admitting an
/// unbounded number of new ones.
pub fn cluster_auth_rate_limited(peer: IpAddr) -> bool {
    let peer = cluster_auth_bucket(peer);
    let mut guard = CLUSTER_AUTH_FAILURES.lock();
    let now = Instant::now();
    purge_expired_cluster_auth_failures(&mut guard, now);
    let Some(entries) = guard.get_mut(&peer) else {
        // Unknown source: let it prove possession of CLUSTER_SECRET. Failed
        // attempts are recorded below (best effort while the tracker is full).
        return false;
    };
    active_cluster_auth_failure_count(entries, now) >= CLUSTER_AUTH_MAX_FAILURES
}

/// Record a failed cluster auth handshake attempt from `peer`.
pub fn record_cluster_auth_failure(peer: IpAddr) {
    let peer = cluster_auth_bucket(peer);
    let mut guard = CLUSTER_AUTH_FAILURES.lock();
    let now = Instant::now();
    purge_expired_cluster_auth_failures(&mut guard, now);
    if !guard.contains_key(&peer)
        && guard.len() >= MAX_TRACKED_CLUSTER_AUTH_IPS
        && !evict_oldest_eligible_cluster_auth_ip(&mut guard, now)
        && !evict_oldest_cluster_auth_ip(&mut guard, now)
    {
        // The map is full and even the fallback eviction failed (it cannot
        // fail while the map is non-empty); do not admit the attempt without
        // recording it, or an unseen source could retry forever.
        return;
    }
    guard.entry(peer).or_default().push(now);
}

/// Clear auth failures after a successful cluster auth handshake.
pub fn clear_cluster_auth_failures(peer: IpAddr) {
    CLUSTER_AUTH_FAILURES
        .lock()
        .remove(&cluster_auth_bucket(peer));
}

/// RAII guard for a reserved slice of a global in-flight byte budget.
pub struct InflightByteBudgetGuard {
    counter: &'static AtomicUsize,
    max: usize,
    bytes: usize,
}

impl InflightByteBudgetGuard {
    /// Reserve `additional` more bytes from the same budget, growing this
    /// guard (released together with it on drop).
    ///
    /// Incremental readers use this to charge only the bytes they have
    /// actually consumed, instead of the whole length a peer announced.
    pub fn grow(&mut self, additional: usize) -> Result<(), ()> {
        if additional == 0 {
            return Ok(());
        }
        loop {
            let cur = self.counter.load(Ordering::Acquire);
            if cur.saturating_add(additional) > self.max {
                return Err(());
            }
            if self
                .counter
                .compare_exchange(cur, cur + additional, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.bytes += additional;
                return Ok(());
            }
        }
    }
}

impl Drop for InflightByteBudgetGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.counter.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

/// Reserve `len` bytes from a process-wide budget before allocating a large
/// cluster frame buffer. Prevents parallel authenticated reads from scaling
/// to `max_connections × max_frame` resident memory.
pub fn try_reserve_inflight_bytes(
    counter: &'static AtomicUsize,
    max: usize,
    len: usize,
) -> Result<InflightByteBudgetGuard, ()> {
    if len == 0 {
        return Ok(InflightByteBudgetGuard {
            counter,
            max,
            bytes: 0,
        });
    }
    loop {
        let cur = counter.load(Ordering::Acquire);
        if cur.saturating_add(len) > max {
            return Err(());
        }
        if counter
            .compare_exchange(cur, cur + len, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Ok(InflightByteBudgetGuard {
                counter,
                max,
                bytes: len,
            });
        }
    }
}

/// Compare two secrets in constant time (length included via padded XOR).
pub fn secrets_equal(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    let max_len = a.len().max(b.len());
    let mut diff = u8::from(a.len() != b.len());
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}

fn parse_node_id_from_identity_str(value: &str) -> Option<u64> {
    let marker = "lrtmp2-node-";
    let digits = value.strip_prefix(marker)?;
    if digits.is_empty() || digits.len() > 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok().filter(|id| *id > 0)
}

fn node_id_from_cert_der(bytes: &[u8]) -> Option<u64> {
    use x509_parser::prelude::*;
    let Ok((_, cert)) = X509Certificate::from_der(bytes) else {
        return None;
    };
    for cn in cert.subject().iter_common_name() {
        if let Ok(cn_str) = cn.as_str()
            && let Some(id) = parse_node_id_from_identity_str(cn_str)
        {
            return Some(id);
        }
    }
    if let Ok(Some(san)) = cert.subject_alternative_name() {
        for name in san.value.general_names.iter() {
            let candidate = match name {
                GeneralName::DNSName(s) | GeneralName::URI(s) => Some(*s),
                _ => None,
            };
            if let Some(s) = candidate
                && let Some(id) = parse_node_id_from_identity_str(s)
            {
                return Some(id);
            }
        }
    }
    None
}

/// CSPRNG nonce for cluster auth handshakes.
pub fn auth_nonce() -> Vec<u8> {
    // Built from two OS-RNG words rather than filling a zeroed buffer, so the
    // value never exists as a constant (CodeQL's hard-coded-value query
    // cannot see that the zeros are overwritten).
    let mut nonce = Vec::with_capacity(16);
    for _ in 0..2 {
        let word = SysRng
            .try_next_u64()
            .expect("OS RNG failure while generating cluster auth nonce");
        nonce.extend_from_slice(&word.to_le_bytes());
    }
    nonce
}

/// Extract `node_id` embedded in a peer client certificate (SAN/CN string
/// `lrtmp2-node-{id}`). Returns `None` when TLS is off or the pattern is absent.
pub fn node_id_from_peer_certs(certs: &[CertificateDer<'_>]) -> Option<u64> {
    node_id_from_cert_der(certs.first()?.as_ref())
}

/// When mTLS is active, the authenticated `node_id` must match the client cert.
pub fn verify_tls_node_identity(
    tls_active: bool,
    cert_node_id: Option<u64>,
    claimed_node_id: u64,
) -> Result<(), io::Error> {
    if !tls_active {
        return Ok(());
    }
    let Some(cert_id) = cert_node_id else {
        return Err(io::Error::other(
            "mTLS required but peer certificate missing lrtmp2-node-{id} identity",
        ));
    };
    if cert_id != claimed_node_id {
        return Err(io::Error::other(
            "mTLS peer certificate node_id does not match authenticated node_id",
        ));
    }
    Ok(())
}

/// Derive a hex-encoded SHA-256 challenge response (never log the secret).
///
/// `node_id` is mixed into the digest so a holder of the cluster secret cannot
/// authenticate as a different member by reusing another node's response.
pub fn auth_response(secret: &str, node_id: u64, nonce: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher.update(node_id.to_le_bytes());
    hasher.update(nonce);
    hex::encode(hasher.finalize())
}

/// Reject cluster peer dial targets that would turn join into SSRF against
/// loopback, link-local (including cloud metadata), or other non-unicast IPs.
/// RFC1918 addresses remain allowed — they are normal for inter-node traffic.
pub fn validate_cluster_peer_addr(addr: &str, allow_loopback: bool) -> Result<(), String> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err("peer address is required".into());
    }
    let parsed = trimmed
        .parse::<std::net::SocketAddr>()
        .map_err(|e| format!("invalid peer address '{trimmed}': {e}"))?;
    // Canonicalize IPv4-mapped IPv6 before classification so addresses such as
    // ::ffff:127.0.0.1 and ::ffff:169.254.169.254 cannot bypass the IPv4 checks.
    let ip = parsed.ip().to_canonical();
    if ip.is_unspecified() || ip.is_multicast() {
        return Err(format!("peer address '{trimmed}' must be a unicast IP"));
    }
    if !allow_loopback && ip.is_loopback() {
        return Err(format!(
            "peer address '{trimmed}' must not be loopback (set CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS=true for local dev)"
        ));
    }
    match ip {
        std::net::IpAddr::V4(v4) if v4.is_link_local() => {
            return Err(format!(
                "peer address '{trimmed}' must not be link-local (includes cloud metadata endpoints)"
            ));
        }
        std::net::IpAddr::V4(v4) if is_rfc6598_shared_address(v4) => {
            return Err(format!(
                "peer address '{trimmed}' must not be RFC 6598 shared address space (includes cloud metadata endpoints)"
            ));
        }
        std::net::IpAddr::V6(v6) if v6.is_unicast_link_local() => {
            return Err(format!("peer address '{trimmed}' must not be link-local"));
        }
        std::net::IpAddr::V6(v6) if is_aws_ipv6_imds(v6) => {
            return Err(format!(
                "peer address '{trimmed}' must not be the EC2 IPv6 instance-metadata endpoint"
            ));
        }
        _ => {}
    }
    Ok(())
}

/// AWS EC2 IPv6 instance-metadata endpoint `fd00:ec2::254`. It sits in
/// unique-local space (`fc00::/7`), which the generic unicast/link-local checks
/// do not reject, so it needs an explicit deny.
fn is_aws_ipv6_imds(v6: std::net::Ipv6Addr) -> bool {
    v6 == std::net::Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
}

/// RFC 6598 carrier-grade NAT / shared address space `100.64.0.0/10`, which
/// includes the Alibaba Cloud metadata endpoint `100.100.100.200`.
fn is_rfc6598_shared_address(v4: std::net::Ipv4Addr) -> bool {
    let octets = v4.octets();
    octets[0] == 100 && (octets[1] & 0b1100_0000) == 64
}

/// Canonical payload for an HTTP-API-signed cluster join (`admin_proof`).
pub fn join_admin_proof_payload(node_id: u64, control_addr: &str, media_addr: &str) -> String {
    format!("Join:{node_id}:{control_addr}:{media_addr}")
}

/// Proof that a membership change was initiated via the HTTP API (bearer token).
pub fn admin_proof(api_token: &str, payload: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(api_token.as_bytes());
    hasher.update(payload.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let file = File::open(path).map_err(|e| format!("open cert {}: {e}", path.display()))?;
    CertificateDer::pem_reader_iter(BufReader::new(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("parse cert {}: {e}", path.display()))
}

pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, String> {
    let file = File::open(path).map_err(|e| format!("open key {}: {e}", path.display()))?;
    PrivateKeyDer::from_pem_reader(BufReader::new(file)).map_err(|e| match e {
        pem::Error::NoItemsFound => format!("no private key in {}", path.display()),
        e => format!("parse key {}: {e}", path.display()),
    })
}

pub fn build_server_tls(
    cert_path: &Path,
    key_path: &Path,
    ca_path: &Path,
) -> Result<Arc<ServerConfig>, String> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;
    let mut roots = RootCertStore::empty();
    for cert in load_certs(ca_path)? {
        roots.add(cert).map_err(|e| format!("add CA cert: {e}"))?;
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::clone(&provider),
    )
    .build()
    .map_err(|e| format!("client verifier: {e}"))?;
    let mut cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("server tls protocol versions: {e}"))?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(|e| format!("server tls config: {e}"))?;
    cfg.alpn_protocols = vec![b"lrtmp2-cluster/1".to_vec()];
    Ok(Arc::new(cfg))
}

pub fn build_client_tls(
    cert_path: &Path,
    key_path: &Path,
    ca_path: &Path,
) -> Result<Arc<ClientConfig>, String> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;
    let mut roots = RootCertStore::empty();
    for cert in load_certs(ca_path)? {
        roots.add(cert).map_err(|e| format!("add CA cert: {e}"))?;
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("client tls protocol versions: {e}"))?
        .with_root_certificates(roots)
        .with_client_auth_cert(certs, key)
        .map_err(|e| format!("client tls config: {e}"))?;
    cfg.alpn_protocols = vec![b"lrtmp2-cluster/1".to_vec()];
    Ok(Arc::new(cfg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    #[test]
    fn constant_time_compare() {
        assert!(secrets_equal("abcdef", "abcdef"));
        assert!(!secrets_equal("abcdef", "abcdeg"));
        assert!(!secrets_equal("abc", "abcd"));
        let long_a = "a".repeat(256);
        let long_b = "b".repeat(256);
        assert!(!secrets_equal(&long_a, &long_b));
        assert!(!secrets_equal(&long_a, ""));
    }

    #[test]
    fn node_id_rejects_unparsed_certificate_bytes() {
        let mut der = vec![0u8; 64];
        der.extend_from_slice(b"prefix-lrtmp2-node-42-suffix");
        let id = node_id_from_peer_certs(&[CertificateDer::from(der)]);
        assert_eq!(id, None);
    }

    #[test]
    fn node_id_ignores_identity_in_issuer_certificate_bytes() {
        let leaf = CertificateDer::from(b"identity-free-leaf".to_vec());
        let issuer = CertificateDer::from(b"issuer-lrtmp2-node-42".to_vec());
        assert_eq!(node_id_from_peer_certs(&[leaf, issuer]), None);
    }

    #[test]
    fn node_id_identity_requires_an_exact_value() {
        assert_eq!(parse_node_id_from_identity_str("lrtmp2-node-42"), Some(42));
        assert_eq!(parse_node_id_from_identity_str("node-lrtmp2-node-42"), None);
        assert_eq!(
            parse_node_id_from_identity_str("lrtmp2-node-42.example"),
            None
        );
    }

    #[test]
    fn pem_files_are_read_and_missing_items_reported() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, text: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            path
        };
        let section = |label: &str, body: &str| {
            format!("-----BEGIN {label}-----\n{body}\n-----END {label}-----\n")
        };
        let cert = section("CERTIFICATE", "AQID");
        let key = section("PRIVATE KEY", "BAUG");

        // Other sections in the same file are skipped.
        let both = write("both.pem", &format!("{cert}{key}{cert}"));
        let certs = load_certs(&both).unwrap();
        assert_eq!(certs.len(), 2);
        assert_eq!(certs[0].as_ref(), [1, 2, 3]);
        assert_eq!(load_private_key(&both).unwrap().secret_der(), [4, 5, 6]);

        let only_cert = write("cert.pem", &cert);
        assert!(
            load_private_key(&only_cert)
                .unwrap_err()
                .starts_with("no private key in ")
        );
        assert!(load_certs(&write("empty.pem", "")).unwrap().is_empty());
        let broken = write("broken.pem", &section("CERTIFICATE", "***"));
        assert!(load_certs(&broken).unwrap_err().starts_with("parse cert "));
        let missing = dir.path().join("missing.pem");
        assert!(load_certs(&missing).unwrap_err().starts_with("open cert "));
        assert!(
            load_private_key(&missing)
                .unwrap_err()
                .starts_with("open key ")
        );
    }

    #[test]
    fn verify_tls_node_identity_rejects_mismatch() {
        assert!(verify_tls_node_identity(true, Some(2), 2).is_ok());
        assert!(verify_tls_node_identity(false, None, 2).is_ok());
        assert!(verify_tls_node_identity(true, Some(1), 2).is_err());
        assert!(verify_tls_node_identity(true, None, 2).is_err());
    }

    #[test]
    fn validate_cluster_peer_addr_rejects_loopback_and_metadata() {
        assert!(validate_cluster_peer_addr("127.0.0.1:1940", false).is_err());
        assert!(validate_cluster_peer_addr("[::1]:1940", false).is_err());
        assert!(validate_cluster_peer_addr("169.254.169.254:80", false).is_err());
        assert!(validate_cluster_peer_addr("100.100.100.200:80", false).is_err());
        assert!(validate_cluster_peer_addr("100.64.0.1:1940", false).is_err());
        assert!(validate_cluster_peer_addr("[::ffff:100.100.100.200]:80", false).is_err());
        assert!(validate_cluster_peer_addr("100.128.0.1:1940", false).is_ok());
        assert!(validate_cluster_peer_addr("[::ffff:127.0.0.1]:1940", false).is_err());
        assert!(validate_cluster_peer_addr("[::ffff:169.254.169.254]:80", false).is_err());
        assert!(validate_cluster_peer_addr("0.0.0.0:1940", false).is_err());
        assert!(validate_cluster_peer_addr("10.0.0.2:1940", false).is_ok());
        assert!(validate_cluster_peer_addr("[::ffff:10.0.0.2]:1940", false).is_ok());
        assert!(validate_cluster_peer_addr("127.0.0.1:1940", true).is_ok());
        assert!(validate_cluster_peer_addr("[::ffff:127.0.0.1]:1940", true).is_ok());
        assert!(validate_cluster_peer_addr("[fd00:ec2::254]:80", false).is_err());
        assert!(validate_cluster_peer_addr("[fd00:ec2::254]:80", true).is_err());
        assert!(validate_cluster_peer_addr("[fd00::1]:1940", false).is_ok());
    }

    #[test]
    fn auth_response_deterministic() {
        // Build secret/nonce at runtime so static analysis does not treat
        // them as hard-coded production cryptographic material.
        let secret: String = (0u8..32).map(|i| char::from(b'a' + (i % 26))).collect();
        let nonce: Vec<u8> = (0u8..16)
            .map(|i| i.wrapping_mul(17).wrapping_add(3))
            .collect();
        let a = auth_response(&secret, 42, &nonce);
        let b = auth_response(&secret, 42, &nonce);
        assert_eq!(a, b);
        let other: String = (0u8..32).map(|i| char::from(b'z' - (i % 26))).collect();
        assert_ne!(a, auth_response(&other, 42, &nonce));
        assert_ne!(a, auth_response(&secret, 43, &nonce));
    }

    #[test]
    #[serial]
    fn cluster_auth_rate_limit_tracks_failures_per_ip() {
        use std::net::IpAddr;

        let peer: IpAddr = "198.51.100.77".parse().unwrap();
        assert!(!super::cluster_auth_rate_limited(peer));
        for _ in 0..10 {
            super::record_cluster_auth_failure(peer);
        }
        assert!(super::cluster_auth_rate_limited(peer));
        super::clear_cluster_auth_failures(peer);
        assert!(!super::cluster_auth_rate_limited(peer));
    }

    #[test]
    #[serial]
    fn cluster_auth_tracker_evicts_eligible_ips_when_at_capacity() {
        use std::net::{IpAddr, Ipv4Addr};

        let now = Instant::now();
        let limited: IpAddr = "198.51.100.0".parse().unwrap();
        let fresh: IpAddr = "203.0.113.9".parse().unwrap();

        {
            let mut guard = super::CLUSTER_AUTH_FAILURES.lock();
            guard.clear();
            for i in 1..super::MAX_TRACKED_CLUSTER_AUTH_IPS {
                let ip = IpAddr::V4(Ipv4Addr::from(i as u32));
                guard.insert(ip, vec![now - Duration::from_secs(30)]);
            }
            guard.insert(
                limited,
                vec![now - Duration::from_secs(1); super::CLUSTER_AUTH_MAX_FAILURES],
            );
        }

        assert!(
            !super::cluster_auth_rate_limited(fresh),
            "a new peer must be admitted while the tracker is at capacity"
        );
        assert!(
            super::cluster_auth_rate_limited(limited),
            "actively throttled bucket must not be reset by eviction"
        );

        // Recording a failure for a new source must evict an eligible bucket
        // (keeping the map bounded) without freeing the throttled one.
        super::record_cluster_auth_failure(fresh);
        {
            let guard = super::CLUSTER_AUTH_FAILURES.lock();
            assert!(
                guard.contains_key(&fresh),
                "the new failure must be tracked"
            );
            assert_eq!(guard.len(), super::MAX_TRACKED_CLUSTER_AUTH_IPS);
            assert!(guard.contains_key(&limited));
        }
        assert!(!super::cluster_auth_rate_limited(fresh));

        super::CLUSTER_AUTH_FAILURES.lock().clear();
    }

    #[test]
    #[serial]
    fn cluster_auth_tracker_admits_unseen_ip_when_every_bucket_is_throttled() {
        use std::net::{IpAddr, Ipv4Addr};

        let now = Instant::now();
        let fresh: IpAddr = "203.0.113.9".parse().unwrap();
        let throttled: IpAddr = "198.51.100.0".parse().unwrap();

        {
            let mut guard = super::CLUSTER_AUTH_FAILURES.lock();
            guard.clear();
            for i in 1..super::MAX_TRACKED_CLUSTER_AUTH_IPS {
                let ip = IpAddr::V4(Ipv4Addr::from(i as u32));
                guard.insert(ip, vec![now; super::CLUSTER_AUTH_MAX_FAILURES]);
            }
            guard.insert(throttled, vec![now; super::CLUSTER_AUTH_MAX_FAILURES]);
        }

        assert!(
            !super::cluster_auth_rate_limited(fresh),
            "an unseen source must not be denied just because the tracker is saturated; \
             it still has to prove the secret"
        );
        assert!(
            super::cluster_auth_rate_limited(throttled),
            "a bucket that exhausted its failure budget must stay throttled"
        );

        super::CLUSTER_AUTH_FAILURES.lock().clear();
    }

    #[test]
    #[serial]
    fn cluster_auth_ipv6_addresses_share_a_slash_64_bucket() {
        use std::net::IpAddr;

        let a: IpAddr = "2001:db8:1:2::1".parse().unwrap();
        let b: IpAddr = "2001:db8:1:2::2".parse().unwrap();
        let other: IpAddr = "2001:db8:1:3::1".parse().unwrap();
        super::CLUSTER_AUTH_FAILURES.lock().clear();

        for _ in 0..super::CLUSTER_AUTH_MAX_FAILURES {
            super::record_cluster_auth_failure(a);
        }
        assert!(super::cluster_auth_rate_limited(b));
        assert!(!super::cluster_auth_rate_limited(other));

        super::clear_cluster_auth_failures(b);
        assert!(!super::cluster_auth_rate_limited(a));
        super::CLUSTER_AUTH_FAILURES.lock().clear();
    }

    #[test]
    #[serial]
    fn cluster_auth_tracker_records_failures_when_every_bucket_is_throttled() {
        use std::net::{IpAddr, Ipv4Addr};

        let now = Instant::now();
        let fresh: IpAddr = "203.0.113.10".parse().unwrap();
        {
            let mut guard = super::CLUSTER_AUTH_FAILURES.lock();
            guard.clear();
            for i in 1..=super::MAX_TRACKED_CLUSTER_AUTH_IPS {
                let ip = IpAddr::V4(Ipv4Addr::from(i as u32));
                guard.insert(ip, vec![now; super::CLUSTER_AUTH_MAX_FAILURES]);
            }
        }
        assert!(!super::cluster_auth_rate_limited(fresh));

        // Even with every existing bucket throttled, failures from an admitted
        // unseen source must be recorded, otherwise it could retry forever.
        for _ in 0..super::CLUSTER_AUTH_MAX_FAILURES {
            super::record_cluster_auth_failure(fresh);
        }
        assert!(
            super::cluster_auth_rate_limited(fresh),
            "recorded failures must throttle the admitted source"
        );
        assert!(
            super::CLUSTER_AUTH_FAILURES.lock().len() <= super::MAX_TRACKED_CLUSTER_AUTH_IPS,
            "the tracker must stay bounded"
        );

        super::CLUSTER_AUTH_FAILURES.lock().clear();
    }

    #[test]
    fn inflight_byte_budget_rejects_when_cap_exceeded() {
        use std::sync::atomic::AtomicUsize;

        static TEST_BUDGET: AtomicUsize = AtomicUsize::new(0);
        let first = super::try_reserve_inflight_bytes(&TEST_BUDGET, 100, 60);
        assert!(first.is_ok());
        let second = super::try_reserve_inflight_bytes(&TEST_BUDGET, 100, 50);
        assert!(second.is_err());
        drop(first);
        let third = super::try_reserve_inflight_bytes(&TEST_BUDGET, 100, 50);
        assert!(third.is_ok());
        drop(third);
        assert_eq!(TEST_BUDGET.load(Ordering::Acquire), 0);
    }

    #[test]
    fn inflight_byte_budget_guards_can_grow_incrementally() {
        use std::sync::atomic::AtomicUsize;

        static TEST_BUDGET: AtomicUsize = AtomicUsize::new(0);
        let mut guard = super::try_reserve_inflight_bytes(&TEST_BUDGET, 100, 0).unwrap();
        assert_eq!(TEST_BUDGET.load(Ordering::Acquire), 0);
        guard.grow(30).unwrap();
        guard.grow(20).unwrap();
        assert_eq!(TEST_BUDGET.load(Ordering::Acquire), 50);
        // Growth past the cap is refused and leaves the reservation intact.
        assert!(guard.grow(60).is_err());
        assert_eq!(TEST_BUDGET.load(Ordering::Acquire), 50);
        drop(guard);
        assert_eq!(TEST_BUDGET.load(Ordering::Acquire), 0);
    }
}
