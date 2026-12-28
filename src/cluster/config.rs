//! Cluster configuration from `.env` + `LRTMP2_CLUSTER_*` overrides.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

/// How [`measure_interface_utilization`](super::admission::measure_interface_utilization)
/// combines RX and TX byte counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BandwidthMode {
    /// Transmit only (default).
    #[default]
    Tx,
    /// Receive only.
    Rx,
    /// `max(rx, tx)`.
    Max,
    /// `rx + tx` (can double-count relay traffic).
    Sum,
}

impl BandwidthMode {
    pub fn parse(val: &str) -> Option<Self> {
        match val.trim().to_ascii_lowercase().as_str() {
            "tx" => Some(Self::Tx),
            "rx" => Some(Self::Rx),
            "max" => Some(Self::Max),
            "sum" => Some(Self::Sum),
            _ => None,
        }
    }

    pub fn combine(self, rx_bps: f64, tx_bps: f64) -> f64 {
        match self {
            Self::Tx => tx_bps,
            Self::Rx => rx_bps,
            Self::Max => rx_bps.max(tx_bps),
            Self::Sum => rx_bps + tx_bps,
        }
    }
}

/// Parsed cluster settings. Validated only when `enabled` is true.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub enabled: bool,
    pub node_id: u64,
    /// Display name in the API and the panel; `node-<id>` when unset.
    pub node_name: Option<String>,
    pub bind: String,
    pub media_bind: String,
    pub bootstrap: bool,
    pub join: Option<String>,
    /// HTTP-API `admin_proof` for [`JoinRequest`] (from `CLUSTER_JOIN_PROOF`).
    pub join_proof: String,
    pub secret: String,
    pub tls_enabled: bool,
    pub tls_cert_file: PathBuf,
    pub tls_key_file: PathBuf,
    pub tls_ca_file: PathBuf,
    pub heartbeat: Duration,
    /// Silence after which a peer counts as DOWN. Unset: derived from
    /// `heartbeat`, see [`Self::peer_timeout`].
    pub node_timeout: Option<Duration>,
    pub capacity: f64,
    pub drain_threshold: f64,
    pub resume_threshold: f64,
    pub bandwidth_interface: String,
    /// How to combine RX/TX when measuring interface utilization (`tx` default).
    pub bandwidth_mode: BandwidthMode,
    pub bandwidth_max_mbps: f64,
    /// Absolute Mbps drain/resume targets from config (kept so a later
    /// `BANDWIDTH_MAX` override can recompute `drain_threshold` /
    /// `resume_threshold` ratios against the new capacity).
    pub drain_at_mbps: Option<f64>,
    pub resume_at_mbps: Option<f64>,
    pub media_replicas: u32,
    pub media_queue_mb: u32,
    /// Queued media older than this (ms) makes the per-peer live-media queue
    /// drop the stream's stale frames and wait for a resync point. `0` =
    /// built-in default (3000 ms, experimental).
    pub media_max_age_ms: u32,
    pub advertise_addr: Option<String>,
    pub media_advertise_addr: Option<String>,
    /// When false (default), join/control/media peer addresses must not target
    /// loopback. Link-local targets (e.g. cloud metadata) are always rejected.
    pub allow_loopback_peer_addrs: bool,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: 0,
            node_name: None,
            bind: "0.0.0.0:1940".to_string(),
            media_bind: "0.0.0.0:1941".to_string(),
            bootstrap: false,
            join: None,
            join_proof: String::new(),
            secret: String::new(),
            tls_enabled: false,
            tls_cert_file: PathBuf::new(),
            tls_key_file: PathBuf::new(),
            tls_ca_file: PathBuf::new(),
            heartbeat: Duration::from_millis(500),
            node_timeout: None,
            capacity: 1.0,
            drain_threshold: 0.85,
            resume_threshold: 0.70,
            bandwidth_interface: String::new(),
            bandwidth_mode: BandwidthMode::Tx,
            bandwidth_max_mbps: 0.0,
            drain_at_mbps: None,
            resume_at_mbps: None,
            media_replicas: 0,
            media_queue_mb: 64,
            media_max_age_ms: 0,
            advertise_addr: None,
            media_advertise_addr: None,
            allow_loopback_peer_addrs: false,
        }
    }
}

/// Longest accepted `CLUSTER_NODE_NAME`, in characters.
const MAX_NODE_NAME_CHARS: usize = 64;

/// Whether `name` can be shown as a node's display name. Also applied to the
/// names peers announce in their heartbeats.
pub fn is_valid_node_name(name: &str) -> bool {
    !name.trim().is_empty()
        && name.chars().count() <= MAX_NODE_NAME_CHARS
        && !name.chars().any(char::is_control)
}

/// The peer timeout without `CLUSTER_NODE_TIMEOUT_MS`: several missed
/// heartbeats, and at least 2 s.
pub fn default_peer_timeout(heartbeat: Duration) -> Duration {
    heartbeat.saturating_mul(5).max(Duration::from_secs(2))
}

fn is_valid_cluster_secret(secret: &str) -> bool {
    secret.len() >= 32
        && secret.len() <= 256
        && secret
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

impl ClusterConfig {
    /// Load cluster keys from a file map only (no process env, no validation).
    pub fn load_file_only_from_kv<F>(mut get_file: F) -> Result<Self, String>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let mut cfg = ClusterConfig::default();
        let mut drain_at_mbps: Option<f64> = None;
        let mut resume_at_mbps: Option<f64> = None;

        let mut apply = |key: &str, val: &str| -> Result<(), String> {
            if apply_bandwidth_kv(&mut cfg, key, val, &mut drain_at_mbps, &mut resume_at_mbps) {
                return Ok(());
            }
            apply_cluster_kv(&mut cfg, key, val)
        };

        for key in CLUSTER_FILE_KEYS {
            if let Some(val) = get_file(key) {
                apply(key, &val)?;
            }
        }

        cfg.drain_at_mbps = drain_at_mbps;
        cfg.resume_at_mbps = resume_at_mbps;
        normalize_absolute_bandwidth_thresholds(&mut cfg, drain_at_mbps, resume_at_mbps);
        Ok(cfg)
    }

    /// Load from an already-parsed `.env` key map plus process environment.
    pub fn load_from_kv<F>(mut get_file: F) -> Result<Self, String>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let mut cfg = ClusterConfig::default();
        let mut drain_at_mbps: Option<f64> = None;
        let mut resume_at_mbps: Option<f64> = None;

        let mut apply = |key: &str, val: &str| -> Result<(), String> {
            if apply_bandwidth_kv(&mut cfg, key, val, &mut drain_at_mbps, &mut resume_at_mbps) {
                return Ok(());
            }
            apply_cluster_kv(&mut cfg, key, val)
        };

        for key in CLUSTER_FILE_KEYS {
            if let Some(val) = get_file(key) {
                apply(key, &val)?;
            }
        }

        // Process env overrides (LRTMP2_CLUSTER_*).
        for (env_key, file_key) in CLUSTER_ENV_OVERRIDES {
            if let Ok(val) = std::env::var(env_key)
                && !val.is_empty()
            {
                apply(file_key, &val)?;
            }
        }

        cfg.drain_at_mbps = drain_at_mbps;
        cfg.resume_at_mbps = resume_at_mbps;
        normalize_absolute_bandwidth_thresholds(&mut cfg, drain_at_mbps, resume_at_mbps);

        if cfg.enabled {
            cfg.validate()?;
        }
        Ok(cfg)
    }

    /// Apply `LRTMP2_CLUSTER_*` process overrides on top of an already-loaded
    /// cluster block (file / previous defaults). Does not rebuild from
    /// [`ClusterConfig::default`], so unspecified keys keep file values.
    pub fn apply_env_overrides_from<F>(&mut self, mut get: F) -> Result<(), String>
    where
        F: FnMut(&str) -> Option<String>,
    {
        for (env_key, file_key) in CLUSTER_ENV_OVERRIDES {
            if let Some(val) = get(env_key).filter(|v| !v.is_empty()) {
                // `apply_bandwidth_kv` needs `&mut self` plus the two absolute
                // fields, so move them out for the call and write them back.
                let (mut abs_drain, mut abs_resume) = (self.drain_at_mbps, self.resume_at_mbps);
                if apply_bandwidth_kv(self, file_key, &val, &mut abs_drain, &mut abs_resume) {
                    self.drain_at_mbps = abs_drain;
                    self.resume_at_mbps = abs_resume;
                    continue;
                }
                apply_cluster_kv(self, file_key, &val)?;
            }
        }
        // Re-ratio retained absolute Mbps targets whenever capacity (or the
        // absolutes themselves) change via env — file load already collapsed
        // them once against the file `BANDWIDTH_MAX`.
        normalize_absolute_bandwidth_thresholds(self, self.drain_at_mbps, self.resume_at_mbps);
        if self.enabled {
            self.validate()?;
        }
        Ok(())
    }

    /// Load from a config file path (same format as server `.env`).
    pub fn load(path: &str) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("Cannot open config file: {path} ({e})"))?;
        let mut map = std::collections::HashMap::new();
        for line in text.lines() {
            if let Some((k, v)) = crate::config::parse_env_line_public(line) {
                map.insert(k, v);
            }
        }
        Self::load_from_kv(|k| map.get(k).cloned())
    }

    /// `CLUSTER_NODE_NAME` and `CLUSTER_NODE_TIMEOUT_MS`.
    fn validate_node_settings(&self) -> Result<(), String> {
        if let Some(name) = self.node_name.as_deref()
            && !is_valid_node_name(name)
        {
            return Err(format!(
                "CLUSTER_NODE_NAME must be 1-{MAX_NODE_NAME_CHARS} characters without control characters"
            ));
        }
        // A heartbeat may take half the timeout (see
        // `network::heartbeat_roundtrip_timeout`); with less than three
        // intervals a single slow one would mark a healthy peer DOWN.
        if let Some(timeout) = self.node_timeout
            && (timeout < self.heartbeat.saturating_mul(3).max(Duration::from_secs(1))
                || timeout > Duration::from_secs(600))
        {
            return Err(
                "CLUSTER_NODE_TIMEOUT_MS must be 1000-600000 and at least three times CLUSTER_HEARTBEAT_MS"
                    .into(),
            );
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 {
            return Err(
                "CLUSTER_NODE_ID must be a positive integer when CLUSTER_ENABLED=true".into(),
            );
        }
        if !is_valid_cluster_secret(&self.secret) {
            return Err(
                "CLUSTER_SECRET must be 32-256 ASCII alphanumeric characters, '-' or '_' when CLUSTER_ENABLED=true"
                    .into(),
            );
        }
        self.validate_node_settings()?;
        validate_bind_addrs(&self.bind, &self.media_bind)?;
        // Peers dial the advertised addresses through
        // `validate_cluster_peer_addr`, which parses a `SocketAddr` and rejects
        // hostnames, loopback (unless allowed), link-local/metadata and other
        // non-dialable targets. Reject a bad or empty configured value up front
        // instead of failing deeper at join.
        if let Some(advertise) = self.advertise_addr.as_deref() {
            advertise.parse::<SocketAddr>().map_err(|e| {
                format!("CLUSTER_ADVERTISE_ADDR must be a literal IP socket address: {e}")
            })?;
            crate::cluster::security::validate_cluster_peer_addr(
                advertise,
                self.allow_loopback_peer_addrs,
            )
            .map_err(|e| format!("CLUSTER_ADVERTISE_ADDR: {e}"))?;
        }
        if let Some(advertise) = self.media_advertise_addr.as_deref() {
            advertise.parse::<SocketAddr>().map_err(|e| {
                format!("CLUSTER_MEDIA_ADVERTISE_ADDR must be a literal IP socket address: {e}")
            })?;
            crate::cluster::security::validate_cluster_peer_addr(
                advertise,
                self.allow_loopback_peer_addrs,
            )
            .map_err(|e| format!("CLUSTER_MEDIA_ADVERTISE_ADDR: {e}"))?;
        }
        if self.bootstrap && self.join.is_some() {
            return Err("CLUSTER_BOOTSTRAP and CLUSTER_JOIN are mutually exclusive".into());
        }
        if !self.bootstrap && self.join.is_none() {
            return Err(
                "When CLUSTER_ENABLED=true set CLUSTER_BOOTSTRAP=true or CLUSTER_JOIN=<addr>"
                    .into(),
            );
        }
        if let Some(join) = self.join.as_deref() {
            join.parse::<SocketAddr>()
                .map_err(|e| format!("CLUSTER_JOIN must be a literal IP socket address: {e}"))?;
            crate::cluster::security::validate_cluster_peer_addr(
                join,
                self.allow_loopback_peer_addrs,
            )
            .map_err(|e| format!("CLUSTER_JOIN: {e}"))?;
        }
        // CLUSTER_JOIN_PROOF is intentionally not required here. Existing members
        // commonly retain CLUSTER_JOIN across restarts and skip the join handshake
        // once durable Raft state is present. Fresh joins are rejected without a
        // proof by network::send_join(), after reseed classification has selected
        // the FreshJoin path.
        if self.tls_enabled {
            if self.tls_cert_file.as_os_str().is_empty()
                || self.tls_key_file.as_os_str().is_empty()
                || self.tls_ca_file.as_os_str().is_empty()
            {
                return Err(
                    "CLUSTER_TLS_ENABLED requires CLUSTER_TLS_CERT_FILE, CLUSTER_TLS_KEY_FILE, and CLUSTER_TLS_CA_FILE"
                        .into(),
                );
            }
            for (label, path) in [
                ("CLUSTER_TLS_CERT_FILE", &self.tls_cert_file),
                ("CLUSTER_TLS_KEY_FILE", &self.tls_key_file),
                ("CLUSTER_TLS_CA_FILE", &self.tls_ca_file),
            ] {
                if !path.is_file() {
                    return Err(format!(
                        "{label} does not exist or is not a file: {}",
                        path.display()
                    ));
                }
            }
        }
        if !self.drain_threshold.is_finite() || !(0.0..=1.0).contains(&self.drain_threshold) {
            return Err("CLUSTER_DRAIN_THRESHOLD must be a finite value in 0.0..=1.0".into());
        }
        if !self.resume_threshold.is_finite() || !(0.0..=1.0).contains(&self.resume_threshold) {
            return Err("CLUSTER_RESUME_THRESHOLD must be a finite value in 0.0..=1.0".into());
        }
        if self.drain_threshold <= self.resume_threshold {
            return Err(
                "CLUSTER_DRAIN_THRESHOLD must be greater than CLUSTER_RESUME_THRESHOLD".into(),
            );
        }
        if !self.capacity.is_finite() || !(0.0..=1.0).contains(&self.capacity) {
            return Err("CLUSTER_CAPACITY must be a finite value between 0.0 and 1.0".into());
        }
        // 0.0 / negative stay legal (bandwidth-based admission is off), but a
        // non-finite value makes utilization NaN, which fails every load
        // comparison open and silently disables load-based draining.
        if !self.bandwidth_max_mbps.is_finite() {
            return Err("CLUSTER_BANDWIDTH_MAX_MBPS must be a finite value".into());
        }
        if self.media_queue_mb == 0 || self.media_queue_mb > 1024 {
            return Err("CLUSTER_MEDIA_QUEUE_MB must be 1–1024".into());
        }
        if self.media_max_age_ms != 0 && !(100..=600_000).contains(&self.media_max_age_ms) {
            return Err("CLUSTER_MEDIA_MAX_AGE_MS must be 0 (default) or 100–600000".into());
        }
        Ok(())
    }

    /// Silence after which a peer counts as DOWN.
    pub fn peer_timeout(&self) -> Duration {
        self.node_timeout
            .unwrap_or_else(|| default_peer_timeout(self.heartbeat))
    }

    /// Peer timeout that the round-trip budget of a heartbeat derives from. A
    /// round waits for its slowest peer, so a long `node_timeout` must not
    /// extend it: the healthy peers would get their heartbeats too late.
    pub fn heartbeat_budget_timeout(&self) -> Duration {
        self.peer_timeout()
            .min(default_peer_timeout(self.heartbeat))
    }

    /// How long a peer stays DOWN before the leader releases its streams.
    /// The peer needs this time to notice its own isolation, so a short
    /// `node_timeout` does not shorten it, but a long one extends it.
    pub fn ownership_release_grace(&self) -> Duration {
        let grace = self.heartbeat.saturating_mul(5);
        self.node_timeout.map_or(grace, |t| t.max(grace))
    }

    pub fn control_socket_addr(&self) -> Result<SocketAddr, String> {
        parse_bind(&self.bind)
    }

    pub fn media_socket_addr(&self) -> Result<SocketAddr, String> {
        parse_bind(&self.media_bind)
    }

    pub fn advertise_control(&self) -> String {
        self.advertise_addr
            .clone()
            .unwrap_or_else(|| advertise_bind(&self.bind))
    }

    pub fn advertise_media(&self) -> String {
        self.media_advertise_addr
            .clone()
            .unwrap_or_else(|| advertise_bind(&self.media_bind))
    }
}

const CLUSTER_FILE_KEYS: &[&str] = &[
    "CLUSTER_ENABLED",
    "CLUSTER_NODE_ID",
    "CLUSTER_NODE_NAME",
    "CLUSTER_BIND",
    "CLUSTER_MEDIA_BIND",
    "CLUSTER_BOOTSTRAP",
    "CLUSTER_JOIN",
    "CLUSTER_JOIN_PROOF",
    "CLUSTER_SECRET",
    "CLUSTER_TLS_ENABLED",
    "CLUSTER_TLS_CERT_FILE",
    "CLUSTER_TLS_KEY_FILE",
    "CLUSTER_TLS_CA_FILE",
    "CLUSTER_HEARTBEAT_MS",
    "CLUSTER_HEARTBEAT_INTERVAL_MS",
    "CLUSTER_NODE_TIMEOUT_MS",
    "CLUSTER_CAPACITY",
    "CLUSTER_CAPACITY_MBPS",
    // Keep absolute targets before ratio thresholds: load_from_kv's threshold
    // handlers clear the matching absolute so an explicit ratio wins.
    "CLUSTER_DRAIN_AT_MBPS",
    "CLUSTER_DRAIN_THRESHOLD",
    "CLUSTER_RESUME_AT_MBPS",
    "CLUSTER_RESUME_THRESHOLD",
    "CLUSTER_BANDWIDTH_INTERFACE",
    "CLUSTER_BANDWIDTH_MODE",
    "CLUSTER_BANDWIDTH_MAX_MBPS",
    "CLUSTER_MEDIA_REPLICAS",
    "CLUSTER_MEDIA_QUEUE_MB",
    "CLUSTER_MEDIA_MAX_AGE_MS",
    "CLUSTER_ADVERTISE_ADDR",
    "CLUSTER_MEDIA_ADVERTISE_ADDR",
    "CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS",
];

const CLUSTER_ENV_OVERRIDES: &[(&str, &str)] = &[
    ("LRTMP2_CLUSTER_ENABLED", "CLUSTER_ENABLED"),
    ("LRTMP2_CLUSTER_NODE_ID", "CLUSTER_NODE_ID"),
    ("LRTMP2_CLUSTER_NODE_NAME", "CLUSTER_NODE_NAME"),
    ("LRTMP2_CLUSTER_BIND", "CLUSTER_BIND"),
    ("LRTMP2_CLUSTER_MEDIA_BIND", "CLUSTER_MEDIA_BIND"),
    ("LRTMP2_CLUSTER_BOOTSTRAP", "CLUSTER_BOOTSTRAP"),
    ("LRTMP2_CLUSTER_JOIN", "CLUSTER_JOIN"),
    ("LRTMP2_CLUSTER_JOIN_PROOF", "CLUSTER_JOIN_PROOF"),
    ("LRTMP2_CLUSTER_SECRET", "CLUSTER_SECRET"),
    ("LRTMP2_CLUSTER_TLS_ENABLED", "CLUSTER_TLS_ENABLED"),
    ("LRTMP2_CLUSTER_TLS_CERT_FILE", "CLUSTER_TLS_CERT_FILE"),
    ("LRTMP2_CLUSTER_TLS_KEY_FILE", "CLUSTER_TLS_KEY_FILE"),
    ("LRTMP2_CLUSTER_TLS_CA_FILE", "CLUSTER_TLS_CA_FILE"),
    ("LRTMP2_CLUSTER_HEARTBEAT_MS", "CLUSTER_HEARTBEAT_MS"),
    (
        "LRTMP2_CLUSTER_HEARTBEAT_INTERVAL_MS",
        "CLUSTER_HEARTBEAT_INTERVAL_MS",
    ),
    ("LRTMP2_CLUSTER_NODE_TIMEOUT_MS", "CLUSTER_NODE_TIMEOUT_MS"),
    ("LRTMP2_CLUSTER_CAPACITY", "CLUSTER_CAPACITY"),
    ("LRTMP2_CLUSTER_CAPACITY_MBPS", "CLUSTER_CAPACITY_MBPS"),
    // Order matters: each `_THRESHOLD` arm clears the matching `_AT_MBPS`
    // absolute, and the trailing normalize re-derives the ratio from a
    // surviving absolute. The threshold keys must therefore be applied last,
    // so an explicit ratio in the environment beats a retained file absolute.
    ("LRTMP2_CLUSTER_DRAIN_AT_MBPS", "CLUSTER_DRAIN_AT_MBPS"),
    ("LRTMP2_CLUSTER_DRAIN_THRESHOLD", "CLUSTER_DRAIN_THRESHOLD"),
    ("LRTMP2_CLUSTER_RESUME_AT_MBPS", "CLUSTER_RESUME_AT_MBPS"),
    (
        "LRTMP2_CLUSTER_RESUME_THRESHOLD",
        "CLUSTER_RESUME_THRESHOLD",
    ),
    (
        "LRTMP2_CLUSTER_BANDWIDTH_INTERFACE",
        "CLUSTER_BANDWIDTH_INTERFACE",
    ),
    ("LRTMP2_CLUSTER_BANDWIDTH_MODE", "CLUSTER_BANDWIDTH_MODE"),
    (
        "LRTMP2_CLUSTER_BANDWIDTH_MAX_MBPS",
        "CLUSTER_BANDWIDTH_MAX_MBPS",
    ),
    ("LRTMP2_CLUSTER_MEDIA_REPLICAS", "CLUSTER_MEDIA_REPLICAS"),
    ("LRTMP2_CLUSTER_MEDIA_QUEUE_MB", "CLUSTER_MEDIA_QUEUE_MB"),
    (
        "LRTMP2_CLUSTER_MEDIA_MAX_AGE_MS",
        "CLUSTER_MEDIA_MAX_AGE_MS",
    ),
    ("LRTMP2_CLUSTER_ADVERTISE_ADDR", "CLUSTER_ADVERTISE_ADDR"),
    (
        "LRTMP2_CLUSTER_MEDIA_ADVERTISE_ADDR",
        "CLUSTER_MEDIA_ADVERTISE_ADDR",
    ),
    (
        "LRTMP2_CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS",
        "CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS",
    ),
];

/// Process-env keys that may override a file-loaded [`ClusterConfig`].
pub const CLUSTER_ENV_OVERRIDE_KEYS: &[&str] = &[
    "LRTMP2_CLUSTER_ENABLED",
    "LRTMP2_CLUSTER_NODE_ID",
    "LRTMP2_CLUSTER_NODE_NAME",
    "LRTMP2_CLUSTER_BIND",
    "LRTMP2_CLUSTER_MEDIA_BIND",
    "LRTMP2_CLUSTER_BOOTSTRAP",
    "LRTMP2_CLUSTER_JOIN",
    "LRTMP2_CLUSTER_JOIN_PROOF",
    "LRTMP2_CLUSTER_SECRET",
    "LRTMP2_CLUSTER_TLS_ENABLED",
    "LRTMP2_CLUSTER_TLS_CERT_FILE",
    "LRTMP2_CLUSTER_TLS_KEY_FILE",
    "LRTMP2_CLUSTER_TLS_CA_FILE",
    "LRTMP2_CLUSTER_HEARTBEAT_MS",
    "LRTMP2_CLUSTER_HEARTBEAT_INTERVAL_MS",
    "LRTMP2_CLUSTER_NODE_TIMEOUT_MS",
    "LRTMP2_CLUSTER_CAPACITY",
    "LRTMP2_CLUSTER_CAPACITY_MBPS",
    "LRTMP2_CLUSTER_DRAIN_THRESHOLD",
    "LRTMP2_CLUSTER_DRAIN_AT_MBPS",
    "LRTMP2_CLUSTER_RESUME_THRESHOLD",
    "LRTMP2_CLUSTER_RESUME_AT_MBPS",
    "LRTMP2_CLUSTER_BANDWIDTH_INTERFACE",
    "LRTMP2_CLUSTER_BANDWIDTH_MODE",
    "LRTMP2_CLUSTER_BANDWIDTH_MAX_MBPS",
    "LRTMP2_CLUSTER_MEDIA_REPLICAS",
    "LRTMP2_CLUSTER_MEDIA_QUEUE_MB",
    "LRTMP2_CLUSTER_MEDIA_MAX_AGE_MS",
    "LRTMP2_CLUSTER_ADVERTISE_ADDR",
    "LRTMP2_CLUSTER_MEDIA_ADVERTISE_ADDR",
    "LRTMP2_CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS",
];

fn apply_cluster_kv(cfg: &mut ClusterConfig, key: &str, val: &str) -> Result<(), String> {
    match key {
        "CLUSTER_ENABLED" => cfg.enabled = parse_bool_strict(val, key)?,
        "CLUSTER_NODE_ID" => {
            if let Ok(v) = val.parse::<u64>() {
                cfg.node_id = v;
            }
        }
        "CLUSTER_BIND" => cfg.bind = val.to_string(),
        "CLUSTER_MEDIA_BIND" => cfg.media_bind = val.to_string(),
        "CLUSTER_BOOTSTRAP" => cfg.bootstrap = parse_bool_strict(val, key)?,
        "CLUSTER_JOIN" => {
            cfg.join = if val.is_empty() {
                None
            } else {
                Some(val.to_string())
            };
        }
        "CLUSTER_JOIN_PROOF" => cfg.join_proof = val.to_string(),
        "CLUSTER_SECRET" => cfg.secret = val.to_string(),
        "CLUSTER_TLS_ENABLED" => cfg.tls_enabled = parse_bool_strict(val, key)?,
        "CLUSTER_TLS_CERT_FILE" => cfg.tls_cert_file = PathBuf::from(val),
        "CLUSTER_TLS_KEY_FILE" => cfg.tls_key_file = PathBuf::from(val),
        "CLUSTER_TLS_CA_FILE" => cfg.tls_ca_file = PathBuf::from(val),
        "CLUSTER_HEARTBEAT_MS" | "CLUSTER_HEARTBEAT_INTERVAL_MS" => {
            if let Ok(ms) = val.parse::<u64>() {
                cfg.heartbeat = Duration::from_millis(ms.clamp(50, 10_000));
            }
        }
        "CLUSTER_NODE_TIMEOUT_MS" => {
            cfg.node_timeout = if val.is_empty() {
                None
            } else {
                let ms = val
                    .parse::<u64>()
                    .map_err(|_| format!("{key} must be a number of milliseconds, got '{val}'"))?;
                Some(Duration::from_millis(ms))
            };
        }
        "CLUSTER_NODE_NAME" => {
            // Display only; node_id remains authoritative.
            cfg.node_name = Some(val.trim().to_string()).filter(|name| !name.is_empty());
        }
        "CLUSTER_CAPACITY" => {
            if let Ok(v) = val.parse::<f64>() {
                cfg.capacity = v;
            }
        }
        "CLUSTER_CAPACITY_MBPS" => {
            if let Ok(v) = val.parse::<f64>() {
                cfg.bandwidth_max_mbps = v;
                // The admission headroom stays as configured: an explicit
                // CLUSTER_CAPACITY=0 (drain-only node) must not be reset to
                // 1.0 by the absolute-capacity alternative. The unset default
                // is already 1.0.
            }
        }
        "CLUSTER_DRAIN_THRESHOLD" => {
            if let Ok(v) = val.parse::<f64>() {
                cfg.drain_threshold = v;
            }
        }
        "CLUSTER_DRAIN_AT_MBPS" => {
            // Handled in a second pass after BANDWIDTH_MAX_MBPS is known.
            let _ = val;
        }
        "CLUSTER_RESUME_THRESHOLD" => {
            if let Ok(v) = val.parse::<f64>() {
                cfg.resume_threshold = v;
            }
        }
        "CLUSTER_RESUME_AT_MBPS" => {
            // Handled in a second pass after BANDWIDTH_MAX_MBPS is known.
            let _ = val;
        }
        "CLUSTER_BANDWIDTH_MODE" => {
            if let Some(mode) = BandwidthMode::parse(val) {
                cfg.bandwidth_mode = mode;
            }
        }
        "CLUSTER_BANDWIDTH_INTERFACE" => cfg.bandwidth_interface = val.to_string(),
        "CLUSTER_BANDWIDTH_MAX_MBPS" => {
            if let Ok(v) = val.parse::<f64>() {
                cfg.bandwidth_max_mbps = v;
            }
        }
        "CLUSTER_MEDIA_REPLICAS" => {
            if let Ok(v) = val.parse::<u32>() {
                cfg.media_replicas = v.min(8);
            }
        }
        "CLUSTER_MEDIA_QUEUE_MB" => {
            if let Ok(v) = val.parse::<u32>() {
                cfg.media_queue_mb = v;
            }
        }
        "CLUSTER_MEDIA_MAX_AGE_MS" => {
            if let Ok(v) = val.parse::<u32>() {
                cfg.media_max_age_ms = v;
            }
        }
        "CLUSTER_ADVERTISE_ADDR" => cfg.advertise_addr = Some(val.to_string()),
        "CLUSTER_MEDIA_ADVERTISE_ADDR" => cfg.media_advertise_addr = Some(val.to_string()),
        "CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS" => {
            cfg.allow_loopback_peer_addrs = parse_bool_strict(val, key)?;
        }
        _ => {}
    }
    Ok(())
}

fn parse_bool_strict(val: &str, key: &str) -> Result<bool, String> {
    // Accept the common spellings the main server config accepts; previously
    // mixed-case (True/On) and on/off were hard startup errors.
    match val.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => Err(format!(
            "invalid boolean for {key}: '{other}' (expected true/false/1/0/yes/no/on/off)"
        )),
    }
}

/// Apply one of the four cluster bandwidth keys, returning `true` when the key
/// was handled. `abs_drain` / `abs_resume` track the absolute targets so that
/// an explicit ratio can clear the one it overrides (see
/// [`apply_ratio_threshold`]) instead of being re-derived away.
fn apply_bandwidth_kv(
    cfg: &mut ClusterConfig,
    key: &str,
    val: &str,
    abs_drain: &mut Option<f64>,
    abs_resume: &mut Option<f64>,
) -> bool {
    match key {
        "CLUSTER_DRAIN_AT_MBPS" => {
            if let Ok(mbps) = val.parse::<f64>() {
                *abs_drain = Some(mbps);
            }
            true
        }
        "CLUSTER_RESUME_AT_MBPS" => {
            if let Ok(mbps) = val.parse::<f64>() {
                *abs_resume = Some(mbps);
            }
            true
        }
        "CLUSTER_DRAIN_THRESHOLD" => {
            apply_ratio_threshold(cfg, abs_drain, val, true);
            true
        }
        "CLUSTER_RESUME_THRESHOLD" => {
            apply_ratio_threshold(cfg, abs_resume, val, false);
            true
        }
        _ => false,
    }
}

/// Apply an explicit `CLUSTER_DRAIN_THRESHOLD` / `CLUSTER_RESUME_THRESHOLD`
/// ratio, clearing the absolute target it overrides.
///
/// An explicit ratio must beat a retained absolute: `normalize_absolute_bandwidth_thresholds`
/// would otherwise re-derive the ratio from the absolute and silently undo the
/// override, so a config file and the environment would configure different
/// admission thresholds for the same keys. Only a value that parses may clear
/// the absolute, so an invalid one cannot discard the target normalize needs.
/// `is_drain` selects which of the pair is being set.
fn apply_ratio_threshold(
    cfg: &mut ClusterConfig,
    absolute: &mut Option<f64>,
    val: &str,
    is_drain: bool,
) {
    if let Ok(v) = val.parse::<f64>() {
        *absolute = None;
        if is_drain {
            cfg.drain_threshold = v;
        } else {
            cfg.resume_threshold = v;
        }
    }
}

/// Convert absolute Mbps thresholds once `bandwidth_max_mbps` is finalized.
fn normalize_absolute_bandwidth_thresholds(
    cfg: &mut ClusterConfig,
    drain_at_mbps: Option<f64>,
    resume_at_mbps: Option<f64>,
) {
    if cfg.bandwidth_max_mbps <= 0.0 {
        return;
    }
    if let Some(mbps) = drain_at_mbps {
        cfg.drain_threshold = (mbps / cfg.bandwidth_max_mbps).clamp(0.0, 1.0);
    }
    if let Some(mbps) = resume_at_mbps {
        cfg.resume_threshold = (mbps / cfg.bandwidth_max_mbps).clamp(0.0, 1.0);
    }
}

/// Validate the control/media bind strings and reject port 0, which cannot be
/// derived into a dialable advertised address.
fn validate_bind_addrs(bind: &str, media_bind: &str) -> Result<(), String> {
    let control = parse_bind(bind).map_err(|e| format!("CLUSTER_BIND: {e}"))?;
    let media = parse_bind(media_bind).map_err(|e| format!("CLUSTER_MEDIA_BIND: {e}"))?;
    if control.port() == 0 {
        return Err("CLUSTER_BIND must not use port 0".into());
    }
    if media.port() == 0 {
        return Err("CLUSTER_MEDIA_BIND must not use port 0".into());
    }
    Ok(())
}

fn parse_bind(bind: &str) -> Result<SocketAddr, String> {
    bind.parse::<SocketAddr>()
        .or_else(|_| format!("127.0.0.1:{bind}").parse())
        .map_err(|e| format!("invalid bind '{bind}': {e}"))
}

/// Normalize a bind value into an address peers can actually dial.
///
/// `parse_bind` accepts the port-only spelling (`CLUSTER_BIND=1940`), so the
/// advertise path must apply the same normalization instead of handing peers
/// the raw `"1940"` string.
fn advertise_bind(bind: &str) -> String {
    if let Ok(addr) = bind.parse::<SocketAddr>() {
        if addr.ip().is_unspecified() {
            return format!("127.0.0.1:{}", addr.port());
        }
        // Preserve the operator's exact spelling for a valid address: join
        // proofs are minted over the advertised string, so normalizing an
        // equivalent IPv6 form would invalidate them.
        return bind.to_string();
    }
    match parse_bind(bind) {
        Ok(addr) => addr.to_string(),
        Err(_) => bind.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn boolean_spellings_are_case_insensitive() {
        for value in ["true", "TRUE", "True", "on", "ON", "yes", "1"] {
            assert!(parse_bool_strict(value, "TEST").unwrap(), "{value}");
        }
        for value in ["false", "FALSE", "False", "off", "OFF", "no", "0"] {
            assert!(!parse_bool_strict(value, "TEST").unwrap(), "{value}");
        }
        assert!(parse_bool_strict("maybe", "TEST").is_err());
    }

    #[test]
    fn cluster_secret_rejects_short_values() {
        assert!(!is_valid_cluster_secret("short"));
        assert!(!is_valid_cluster_secret("0123456789abcdef"));
        assert!(is_valid_cluster_secret("0123456789abcdef0123456789abcdef"));
    }

    #[test]
    fn disabled_by_default() {
        let cfg = ClusterConfig::load_from_kv(|_| None).unwrap();
        assert!(!cfg.enabled);
    }

    #[test]
    fn enabled_requires_secret_and_node_id() {
        let map = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "short"),
        ]);
        let err =
            ClusterConfig::load_from_kv(|k| map.get(k).map(|s| (*s).to_string())).unwrap_err();
        assert!(err.contains("CLUSTER_SECRET"));
    }

    #[test]
    fn valid_bootstrap_config() {
        let map = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
            ("CLUSTER_BIND", "127.0.0.1:1940"),
            ("CLUSTER_MEDIA_BIND", "127.0.0.1:1941"),
        ]);
        let cfg = ClusterConfig::load_from_kv(|k| map.get(k).map(|s| (*s).to_string())).unwrap();
        assert!(cfg.enabled);
        assert_eq!(cfg.node_id, 1);
        assert!(cfg.bootstrap);
    }

    #[test]
    fn join_addr_rejects_ssrf_targets() {
        let base = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "2"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
            ("CLUSTER_BIND", "10.0.0.2:1940"),
            ("CLUSTER_MEDIA_BIND", "10.0.0.2:1941"),
        ]);

        let mut ok = base.clone();
        ok.insert("CLUSTER_JOIN", "10.0.0.1:1940");
        let cfg = ClusterConfig::load_from_kv(|k| ok.get(k).map(|s| (*s).to_string())).unwrap();
        assert!(cfg.validate().is_ok());

        let mut metadata = base.clone();
        metadata.insert("CLUSTER_JOIN", "169.254.169.254:1940");
        let err =
            ClusterConfig::load_from_kv(|k| metadata.get(k).map(|s| (*s).to_string())).unwrap_err();
        assert!(err.contains("CLUSTER_JOIN"), "{err}");
    }

    #[test]
    fn port_only_bind_is_normalized_for_advertising() {
        let cfg = ClusterConfig {
            bind: "1940".to_string(),
            media_bind: "1941".to_string(),
            ..ClusterConfig::default()
        };
        assert_eq!(cfg.advertise_control(), "127.0.0.1:1940");
        assert_eq!(cfg.advertise_media(), "127.0.0.1:1941");
    }

    #[test]
    fn zero_bind_port_is_rejected() {
        assert!(validate_bind_addrs("127.0.0.1:0", "127.0.0.1:1941").is_err());
        assert!(validate_bind_addrs("127.0.0.1:1940", "127.0.0.1:0").is_err());
        assert!(validate_bind_addrs("1940", "127.0.0.1:1941").is_ok());
    }

    #[test]
    fn valid_bind_spelling_is_preserved_for_advertising() {
        let cfg = ClusterConfig {
            bind: "[fd00:0000:0000:0000:0000:0000:0000:0002]:1940".to_string(),
            ..ClusterConfig::default()
        };
        assert_eq!(
            cfg.advertise_control(),
            "[fd00:0000:0000:0000:0000:0000:0000:0002]:1940"
        );
    }

    #[test]
    fn wildcard_bind_is_rewritten_for_advertising() {
        let cfg = ClusterConfig {
            bind: "0.0.0.0:1940".to_string(),
            media_bind: "[::]:1941".to_string(),
            ..ClusterConfig::default()
        };
        assert_eq!(cfg.advertise_control(), "127.0.0.1:1940");
        assert_eq!(cfg.advertise_media(), "127.0.0.1:1941");
    }

    #[test]
    fn advertise_addr_must_be_literal_ip() {
        let base = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
            ("CLUSTER_BIND", "127.0.0.1:1940"),
            ("CLUSTER_MEDIA_BIND", "127.0.0.1:1941"),
        ]);

        let mut ok = base.clone();
        ok.insert("CLUSTER_ADVERTISE_ADDR", "10.0.0.1:1940");
        ok.insert("CLUSTER_MEDIA_ADVERTISE_ADDR", "10.0.0.1:1941");
        let cfg = ClusterConfig::load_from_kv(|k| ok.get(k).map(|s| (*s).to_string())).unwrap();
        assert!(cfg.validate().is_ok());

        let mut bad = base.clone();
        bad.insert("CLUSTER_ADVERTISE_ADDR", "node1.example.com:1940");
        let err =
            ClusterConfig::load_from_kv(|k| bad.get(k).map(|s| (*s).to_string())).unwrap_err();
        assert!(err.contains("CLUSTER_ADVERTISE_ADDR"), "{err}");

        let mut empty = base.clone();
        empty.insert("CLUSTER_ADVERTISE_ADDR", "");
        let err =
            ClusterConfig::load_from_kv(|k| empty.get(k).map(|s| (*s).to_string())).unwrap_err();
        assert!(err.contains("CLUSTER_ADVERTISE_ADDR"), "{err}");

        let mut metadata = base.clone();
        metadata.insert("CLUSTER_ADVERTISE_ADDR", "169.254.169.254:1940");
        let err =
            ClusterConfig::load_from_kv(|k| metadata.get(k).map(|s| (*s).to_string())).unwrap_err();
        assert!(err.contains("CLUSTER_ADVERTISE_ADDR"), "{err}");

        let mut loopback = base.clone();
        loopback.insert("CLUSTER_ADVERTISE_ADDR", "127.0.0.1:1940");
        let err =
            ClusterConfig::load_from_kv(|k| loopback.get(k).map(|s| (*s).to_string())).unwrap_err();
        assert!(err.contains("CLUSTER_ADVERTISE_ADDR"), "{err}");

        let mut loopback_ok = base.clone();
        loopback_ok.insert("CLUSTER_ADVERTISE_ADDR", "127.0.0.1:1940");
        loopback_ok.insert("CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS", "true");
        let cfg =
            ClusterConfig::load_from_kv(|k| loopback_ok.get(k).map(|s| (*s).to_string())).unwrap();
        assert!(cfg.validate().is_ok());

        let mut bad_media = base;
        bad_media.insert("CLUSTER_MEDIA_ADVERTISE_ADDR", "node1.example.com:1941");
        let err = ClusterConfig::load_from_kv(|k| bad_media.get(k).map(|s| (*s).to_string()))
            .unwrap_err();
        assert!(err.contains("CLUSTER_MEDIA_ADVERTISE_ADDR"), "{err}");
    }

    #[test]
    fn env_threshold_override_beats_file_absolute_mbps() {
        let mut cfg = ClusterConfig {
            drain_at_mbps: Some(800.0),
            resume_at_mbps: Some(500.0),
            bandwidth_max_mbps: 1000.0,
            drain_threshold: 0.8,
            resume_threshold: 0.5,
            ..ClusterConfig::default()
        };
        cfg.apply_env_overrides_from(|k| match k {
            "LRTMP2_CLUSTER_DRAIN_THRESHOLD" => Some("0.95".to_string()),
            "LRTMP2_CLUSTER_RESUME_THRESHOLD" => Some("0.55".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(cfg.drain_threshold, 0.95);
        assert_eq!(cfg.resume_threshold, 0.55);
        assert_eq!(cfg.drain_at_mbps, None);
        assert_eq!(cfg.resume_at_mbps, None);
    }

    #[test]
    fn invalid_env_threshold_keeps_file_absolute_for_recompute() {
        let mut cfg = ClusterConfig {
            drain_at_mbps: Some(800.0),
            resume_at_mbps: Some(500.0),
            bandwidth_max_mbps: 1000.0,
            drain_threshold: 0.8,
            resume_threshold: 0.5,
            ..ClusterConfig::default()
        };
        cfg.apply_env_overrides_from(|k| match k {
            "LRTMP2_CLUSTER_DRAIN_THRESHOLD" => Some("not-a-number".to_string()),
            "LRTMP2_CLUSTER_RESUME_THRESHOLD" => Some("not-a-number".to_string()),
            "LRTMP2_CLUSTER_BANDWIDTH_MAX_MBPS" => Some("2000".to_string()),
            _ => None,
        })
        .unwrap();
        // The invalid overrides are ignored, the retained absolutes survive,
        // and re-normalization recalculates them against the new capacity.
        assert_eq!(cfg.drain_at_mbps, Some(800.0));
        assert_eq!(cfg.resume_at_mbps, Some(500.0));
        assert_eq!(cfg.drain_threshold, 0.4);
        assert_eq!(cfg.resume_threshold, 0.25);
    }

    #[test]
    fn absolute_bandwidth_thresholds_normalize_after_max() {
        let map = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
            ("CLUSTER_DRAIN_AT_MBPS", "800"),
            ("CLUSTER_RESUME_AT_MBPS", "500"),
            ("CLUSTER_BANDWIDTH_MAX_MBPS", "1000"),
        ]);
        let cfg = ClusterConfig::load_from_kv(|k| map.get(k).map(|s| (*s).to_string())).unwrap();
        assert!((cfg.drain_threshold - 0.8).abs() < f64::EPSILON);
        assert!((cfg.resume_threshold - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn absolute_thresholds_reratio_when_max_overridden() {
        let map = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
            ("CLUSTER_DRAIN_AT_MBPS", "800"),
            ("CLUSTER_RESUME_AT_MBPS", "500"),
            ("CLUSTER_BANDWIDTH_MAX_MBPS", "1000"),
        ]);
        let mut cfg =
            ClusterConfig::load_file_only_from_kv(|k| map.get(k).map(|s| (*s).to_string()))
                .unwrap();
        assert!((cfg.drain_threshold - 0.8).abs() < f64::EPSILON);
        let env = HashMap::from([("LRTMP2_CLUSTER_BANDWIDTH_MAX_MBPS", "2000")]);
        cfg.apply_env_overrides_from(|k| env.get(k).map(|s| (*s).to_string()))
            .unwrap();
        assert!((cfg.bandwidth_max_mbps - 2000.0).abs() < f64::EPSILON);
        assert!((cfg.drain_threshold - 0.4).abs() < f64::EPSILON);
        assert!((cfg.resume_threshold - 0.25).abs() < f64::EPSILON);
    }

    /// A config file that sets both an absolute bandwidth target and the
    /// ratio that should win over it.
    fn ratio_beats_absolute_map() -> HashMap<&'static str, &'static str> {
        HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
            ("CLUSTER_DRAIN_AT_MBPS", "800"),
            ("CLUSTER_RESUME_AT_MBPS", "500"),
            ("CLUSTER_BANDWIDTH_MAX_MBPS", "1000"),
            ("CLUSTER_DRAIN_THRESHOLD", "0.91"),
            ("CLUSTER_RESUME_THRESHOLD", "0.42"),
        ])
    }

    fn assert_explicit_ratios_kept(cfg: &ClusterConfig) {
        assert!((cfg.drain_threshold - 0.91).abs() < f64::EPSILON);
        assert!((cfg.resume_threshold - 0.42).abs() < f64::EPSILON);
        assert_eq!(cfg.drain_at_mbps, None);
        assert_eq!(cfg.resume_at_mbps, None);
    }

    #[test]
    fn file_ratio_threshold_beats_absolute_in_load_from_kv() {
        let map = ratio_beats_absolute_map();
        let cfg = ClusterConfig::load_from_kv(|k| map.get(k).map(|s| (*s).to_string())).unwrap();
        assert_explicit_ratios_kept(&cfg);
    }

    #[test]
    fn file_ratio_threshold_beats_absolute_in_load_file_only_from_kv() {
        // load_file_only_from_kv is the loader production actually uses, so it
        // must apply the same precedence as load_from_kv.
        let map = ratio_beats_absolute_map();
        let cfg = ClusterConfig::load_file_only_from_kv(|k| map.get(k).map(|s| (*s).to_string()))
            .unwrap();
        assert_explicit_ratios_kept(&cfg);
    }

    #[test]
    fn invalid_file_ratio_threshold_keeps_absolute_for_normalize() {
        let mut map = ratio_beats_absolute_map();
        // An unparsable ratio must not clear the absolute normalize needs.
        map.insert("CLUSTER_DRAIN_THRESHOLD", "not-a-ratio");
        map.insert("CLUSTER_RESUME_THRESHOLD", "also-bad");
        let cfg = ClusterConfig::load_from_kv(|k| map.get(k).map(|s| (*s).to_string())).unwrap();
        assert_eq!(cfg.drain_at_mbps, Some(800.0));
        assert_eq!(cfg.resume_at_mbps, Some(500.0));
        assert!((cfg.drain_threshold - 0.8).abs() < f64::EPSILON);
        assert!((cfg.resume_threshold - 0.5).abs() < f64::EPSILON);
    }

    fn enabled_with(pairs: &[(&'static str, &'static str)]) -> Result<ClusterConfig, String> {
        let mut map = HashMap::from([
            ("CLUSTER_ENABLED", "true"),
            ("CLUSTER_NODE_ID", "1"),
            ("CLUSTER_BOOTSTRAP", "true"),
            ("CLUSTER_SECRET", "0123456789abcdef0123456789abcdef"),
        ]);
        map.extend(pairs.iter().copied());
        ClusterConfig::load_from_kv(|k| map.get(k).map(|s| (*s).to_string()))
    }

    #[test]
    fn node_name_is_trimmed_and_checked() {
        assert_eq!(enabled_with(&[]).unwrap().node_name, None);
        let named = |name| enabled_with(&[("CLUSTER_NODE_NAME", name)]);
        assert_eq!(
            named(" fra-1 ").unwrap().node_name.as_deref(),
            Some("fra-1")
        );
        assert_eq!(named("  ").unwrap().node_name, None);
        assert!(
            named("a\u{1b}[31mb")
                .unwrap_err()
                .contains("CLUSTER_NODE_NAME")
        );
        assert!(is_valid_node_name(&"ä".repeat(64)));
        assert!(!is_valid_node_name(&"a".repeat(65)));
    }

    #[test]
    fn node_timeout_sets_the_peer_timeout() {
        let unset = enabled_with(&[]).unwrap();
        assert_eq!(unset.peer_timeout(), Duration::from_millis(2500));
        assert_eq!(unset.ownership_release_grace(), Duration::from_millis(2500));

        let timeout = |ms| enabled_with(&[("CLUSTER_NODE_TIMEOUT_MS", ms)]);
        let long = timeout("8000").unwrap();
        assert_eq!(long.peer_timeout(), Duration::from_secs(8));
        assert_eq!(long.ownership_release_grace(), Duration::from_secs(8));
        // One unreachable peer must not delay the heartbeats to the others.
        assert_eq!(
            long.heartbeat_budget_timeout(),
            unset.heartbeat_budget_timeout()
        );
        // A short timeout detects faster but releases ownership no earlier.
        let short = timeout("1500").unwrap();
        assert_eq!(short.peer_timeout(), Duration::from_millis(1500));
        assert_eq!(short.ownership_release_grace(), Duration::from_millis(2500));
        assert_eq!(
            short.heartbeat_budget_timeout(),
            Duration::from_millis(1500)
        );

        for bad in ["1499", "999", "0", "600001", "-1", "5s"] {
            assert!(
                timeout(bad)
                    .unwrap_err()
                    .contains("CLUSTER_NODE_TIMEOUT_MS"),
                "{bad}"
            );
        }
    }
}
