//! `.env`-style configuration file parsing.

use std::net::IpAddr;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// RTMP listener, e.g. "0.0.0.0:1935". Always active.
    pub rtmp_bind: String,
    pub rtmp_max_conn: i32,
    /// Max active RTMP connections retained per remote peer IP, passed
    /// through to `librtmp2::types::ServerConfig::max_connections_per_addr`.
    /// librtmp2 treats 0/negative as "use its built-in default of 4", which
    /// would silently start rejecting legitimate connections for deployments
    /// behind NAT/a load balancer/a proxy where many clients share one
    /// source IP. Defaults to `i32::MAX` here to preserve the pre-upgrade
    /// behavior of no per-IP cap (only the global `rtmp_max_conn` applies);
    /// operators who want the cap can set it explicitly.
    pub rtmp_max_connections_per_addr: i32,
    /// Max incomplete TLS handshakes retained per remote peer IP before the
    /// oldest is evicted, passed through to
    /// `librtmp2::types::ServerConfig::max_pending_tls_per_addr`. Same
    /// 0/negative-falls-back-to-built-in-default-of-4 semantics and the same
    /// NAT/load-balancer/proxy surprise potential as
    /// `rtmp_max_connections_per_addr`, so it defaults to `i32::MAX` too.
    /// librtmp2 also caps the *global* number of pending handshakes (bounded
    /// by `rtmp_max_conn` when finite, or 128 when unlimited), so this is a
    /// per-IP fairness knob layered on top of that global cap, not the only
    /// defense against a handshake flood; set it explicitly if one address
    /// monopolizing the pending-handshake budget is a concern.
    pub rtmp_max_pending_tls_per_addr: i32,
    /// Drop RTMP peers that never complete publish/play auth within this window.
    pub rtmp_idle_timeout_secs: u64,

    /// Per-connection reassembly buffer cap (megabytes).
    pub rtmp_max_reassembly_mb: u32,
    /// Server-wide stream codec cache cap (megabytes).
    pub rtmp_max_cache_mb: u32,
    /// Per-publisher relay queue cap (megabytes).
    pub rtmp_max_relay_queue_mb: u32,

    /// RTMPS (TLS) — off by default. When enabled, a second RTMPS listener
    /// is started on `rtmps_bind` *alongside* the plaintext `rtmp_bind`
    /// listener — both accept connections at the same time.
    pub tls_enabled: bool,
    pub tls_cert_file: String,
    pub tls_key_file: String,
    /// RTMPS listener, e.g. "0.0.0.0:1936". Only bound when `tls_enabled`.
    pub rtmps_bind: String,

    /// HTTP API + UI, e.g. "0.0.0.0:8080"
    pub http_bind: String,
    /// When the TCP peer is one of these addresses, derive the client IP from
    /// the rightmost `X-Forwarded-For` hop (the address appended by the
    /// immediate trusted proxy). `X-Real-IP` is intentionally not trusted, as
    /// proxies that don't set it themselves may pass a client-supplied value
    /// through unmodified.
    pub http_trusted_proxies: Vec<IpAddr>,

    /// HTTP rate-limit sliding window (seconds).
    pub http_rate_limit_window_secs: u64,
    /// Max requests per window for `/api/*` routes.
    pub http_rate_limit_api: usize,
    /// Max requests per window for `/stats*` routes.
    pub http_rate_limit_stats: usize,
    /// Max requests per window for all other HTTP routes.
    pub http_rate_limit_default: usize,
    /// Max HTTP connections open at the same time. The server uses at most
    /// half of the process' open-file limit, whatever is configured here.
    pub http_max_connections: usize,
    /// Maximum accepted HTTP request body size (bytes).
    pub http_max_body_bytes: usize,

    /// Populated at startup from the database, never from the config file.
    pub api_token: String,

    /// Path the config was loaded from, kept for diagnostics/reload support.
    pub config_file: String,

    /// 0=error, 1=warn, 2=info, 3=debug
    pub log_level: i32,
    pub log_file: String,
    /// How much of an IP address log lines show; `None` leaves it to
    /// `privacy_mode`.
    pub log_ip: Option<crate::logger::IpDisplay>,
    /// Data protection preset: shortens IP addresses in the log.
    pub privacy_mode: bool,

    /// Optional HA cluster settings (compiled only with `--features cluster`).
    /// Runtime default remains disabled (`CLUSTER_ENABLED=false`).
    #[cfg(feature = "cluster")]
    pub cluster: crate::cluster::ClusterConfig,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            rtmp_bind: "0.0.0.0:1935".to_string(),
            rtmp_max_conn: 100,
            rtmp_max_connections_per_addr: i32::MAX,
            rtmp_max_pending_tls_per_addr: i32::MAX,
            rtmp_idle_timeout_secs: 30,
            rtmp_max_reassembly_mb: 32,
            rtmp_max_cache_mb: 64,
            rtmp_max_relay_queue_mb: 8,
            tls_enabled: false,
            tls_cert_file: String::new(),
            tls_key_file: String::new(),
            rtmps_bind: "0.0.0.0:1936".to_string(),
            http_bind: "0.0.0.0:8080".to_string(),
            http_trusted_proxies: Vec::new(),
            http_rate_limit_window_secs: 60,
            http_rate_limit_api: 120,
            http_rate_limit_stats: 300,
            http_rate_limit_default: 60,
            http_max_connections: 1024,
            http_max_body_bytes: 64 * 1024,
            api_token: String::new(),
            config_file: String::new(),
            log_level: 2,
            log_file: String::new(),
            log_ip: None,
            privacy_mode: false,
            #[cfg(feature = "cluster")]
            cluster: crate::cluster::ClusterConfig::default(),
        }
    }
}

impl ServerConfig {
    /// How much of an IP address log lines show.
    pub fn ip_display(&self) -> crate::logger::IpDisplay {
        use crate::logger::IpDisplay;
        self.log_ip.unwrap_or(if self.privacy_mode {
            IpDisplay::Net24
        } else {
            IpDisplay::Full
        })
    }

    /// Memory limits passed into the librtmp2 server instance.
    pub fn rtmp_resource_limits(&self) -> librtmp2::ResourceLimits {
        librtmp2::ResourceLimits {
            max_stream_cache_bytes: mb_to_bytes(self.rtmp_max_cache_mb),
            max_reassembly_bytes: mb_to_bytes(self.rtmp_max_reassembly_mb),
            max_pending_relay_bytes: mb_to_bytes(self.rtmp_max_relay_queue_mb),
        }
    }

    /// HTTP rate-limit settings for the Axum middleware.
    pub fn http_rate_limit_config(&self) -> crate::rate_limit::HttpRateLimitConfig {
        crate::rate_limit::HttpRateLimitConfig {
            window: Duration::from_secs(self.http_rate_limit_window_secs),
            api_max: self.http_rate_limit_api,
            stats_max: self.http_rate_limit_stats,
            default_max: self.http_rate_limit_default,
        }
    }

    /// Port `rtmp_bind` actually binds to (parsed from "host:port", or the
    /// RTMP default 1935 when the bind string carries no port of its own).
    pub fn rtmp_port(&self) -> u16 {
        port_of(&self.rtmp_bind, 1935)
    }

    /// Port `rtmps_bind` actually binds to (parsed from "host:port", or the
    /// RTMPS default 1936 when the bind string carries no port of its own).
    pub fn rtmps_port(&self) -> u16 {
        port_of(&self.rtmps_bind, 1936)
    }
}

/// Extract the port number a "host:port" string resolves to, mirroring
/// `librtmp2::net::split_host_port` (the actual bind-time parser): whenever
/// the input carries no port of its own, the *default* port is what's
/// actually bound, not 0. Ways a bind string can carry no port:
/// - `"[v6addr]"` — bracketed IPv6 with nothing after the closing `]`.
/// - zero `:` — a bare host/IPv4 literal with no port, e.g. `"127.0.0.1"`.
/// - 2+ `:` with no brackets — a bare IPv6 literal with no port of its own,
///   e.g. `"::1"` (naively splitting on the last `:` would misparse its
///   final hextet as a port).
///
/// The only case with an explicit port is `"[v6addr]:port"` or exactly one
/// unbracketed `:` (`"host:port"`).
/// Host portion of a "host:port" bind string, with IPv6 bracketing when needed.
/// Mirrors the host parsing rules used by `port_of` and `server::bind_with_default_port`.
fn bind_host_of(bind: &str) -> String {
    let bind = bind.trim();
    if let Some(bracket_end) = bind.rfind(']') {
        return bind[..=bracket_end].to_string();
    }
    let colon_count = bind.chars().filter(|&c| c == ':').count();
    match colon_count {
        0 => bind.to_string(),
        1 => match bind.rsplit_once(':') {
            Some((host, port)) if port.parse::<u16>().is_ok() => host.to_string(),
            Some((host, _)) => host.to_string(),
            None => bind.to_string(),
        },
        _ => format!("[{bind}]"),
    }
}

/// Replace the port in a bind string while preserving the configured host.
pub fn set_bind_port(bind: &str, new_port: u16) -> String {
    format!("{}:{new_port}", bind_host_of(bind))
}

fn port_of(bind: &str, default: u16) -> u16 {
    let bind = bind.trim();
    if let Some(bracket_end) = bind.rfind(']') {
        return bind[bracket_end + 1..]
            .strip_prefix(':')
            .and_then(|port| port.parse::<u16>().ok())
            .unwrap_or(default);
    }
    if bind.chars().filter(|&c| c == ':').count() != 1 {
        return default;
    }
    bind.rsplit_once(':')
        .and_then(|(_, port)| port.parse::<u16>().ok())
        .unwrap_or(default)
}

fn mb_to_bytes(mb: u32) -> usize {
    (mb as usize).saturating_mul(1024 * 1024)
}

fn clamp_u32(val: u32, min: u32, max: u32) -> u32 {
    val.clamp(min, max)
}

fn parse_mb(val: &str, default: u32, min: u32, max: u32, key: &str) -> u32 {
    match val.parse::<u32>() {
        Ok(v) => clamp_u32(v, min, max),
        Err(_) => {
            eprintln!("Config: ignoring invalid {key} value '{val}'");
            default
        }
    }
}

fn parse_idle_timeout_secs(val: &str) -> u64 {
    match val.parse::<u64>() {
        Ok(v) => v.clamp(5, 600),
        Err(_) => {
            eprintln!("Config: ignoring invalid RTMP_IDLE_TIMEOUT_SECS value '{val}'");
            30
        }
    }
}

fn parse_max_connections(val: &str) -> i32 {
    match val.parse::<i32>() {
        Ok(v) => v.clamp(1, 10_000),
        Err(_) => {
            eprintln!("Config: ignoring invalid RTMP_MAX_CONNECTIONS value '{val}'");
            100
        }
    }
}

/// Parse a boolean config value: `1` / `true` / `yes` / `on` and
/// `0` / `false` / `no` / `off`, case-insensitive. `None` for anything else,
/// so the caller can report the invalid value instead of silently defaulting.
fn parse_bool(val: &str) -> Option<bool> {
    match val.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn parse_per_addr_cap(val: &str, key: &str) -> Option<i32> {
    match val.parse::<i32>() {
        Ok(v) if v > 0 => Some(v),
        // A non-positive value is the documented "no per-IP cap" spelling.
        Ok(_) => Some(i32::MAX),
        Err(_) => {
            eprintln!(
                "Config: ignoring invalid {key} value '{val}'; keeping the configured per-IP cap"
            );
            None
        }
    }
}

fn parse_ip_list(val: &str) -> Vec<IpAddr> {
    val.split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .filter_map(|part| match part.parse::<IpAddr>() {
            Ok(ip) => Some(ip),
            Err(_) => {
                eprintln!("Config: ignoring invalid HTTP_TRUSTED_PROXIES entry '{part}'");
                None
            }
        })
        .collect()
}

fn parse_rate_limit_window_secs(val: &str) -> u64 {
    match val.parse::<u64>() {
        Ok(v) => v.clamp(1, 3600),
        Err(_) => {
            eprintln!("Config: ignoring invalid HTTP_RATE_LIMIT_WINDOW_SECS value '{val}'");
            60
        }
    }
}

fn parse_rate_limit_count(val: &str, max: usize, key: &str) -> Option<usize> {
    match val.parse::<usize>() {
        // 0 is a documented deny-all, not the same as "unset".
        Ok(v) => Some(v.min(max)),
        Err(_) => {
            eprintln!("Config: ignoring invalid {key} value '{val}'");
            None
        }
    }
}

/// Like [`parse_rate_limit_count`], but `off` removes the limit.
fn parse_stats_rate_limit(val: &str, key: &str) -> Option<usize> {
    if val.eq_ignore_ascii_case("off") {
        return Some(crate::rate_limit::RATE_LIMIT_OFF);
    }
    parse_rate_limit_count(val, 10_000, key)
}

fn parse_max_body_bytes(val: &str) -> usize {
    match val.parse::<usize>() {
        Ok(v) => v.clamp(1024, 16 * 1024 * 1024),
        Err(_) => {
            eprintln!("Config: ignoring invalid HTTP_MAX_BODY_BYTES value '{val}'");
            64 * 1024
        }
    }
}

/// Parse a single `.env` line into a (key, value) pair, skipping comments and blanks.
#[cfg(feature = "cluster")]
pub(crate) fn parse_env_line_public(line: &str) -> Option<(String, String)> {
    parse_env_line(line)
}

/// Parse a single `.env` line into a (key, value) pair, skipping comments and blanks.
fn parse_env_line(line: &str) -> Option<(String, String)> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let (key, val) = line.split_once('=')?;
    let key = key.trim().to_string();
    let val = val.trim();
    // Strip optional surrounding quotes (single or double), but only when both
    // the opening and closing character are present and the string is at least
    // two characters long — a bare `KEY="` would otherwise panic on the slice.
    let is_quoted = val.len() >= 2
        && ((val.starts_with('"') && val.ends_with('"'))
            || (val.starts_with('\'') && val.ends_with('\'')));
    let val = if is_quoted {
        &val[1..val.len() - 1]
    } else {
        val
    };
    Some((key, val.to_string()))
}

/// Apply a key/value pair from the config file to `config`.
/// `API_TOKEN` / `LRTMP2_API_TOKEN` are intentionally not handled here; the token
/// is managed by the database layer and may be seeded from `LRTMP2_API_TOKEN` at bootstrap.
fn apply_kv(config: &mut ServerConfig, key: &str, val: &str) {
    match key {
        "RTMP_BIND" => config.rtmp_bind = val.to_string(),
        "RTMP_MAX_CONNECTIONS" => config.rtmp_max_conn = parse_max_connections(val),
        "RTMP_MAX_CONNECTIONS_PER_ADDR" => {
            if let Some(v) = parse_per_addr_cap(val, "RTMP_MAX_CONNECTIONS_PER_ADDR") {
                config.rtmp_max_connections_per_addr = v;
            }
        }
        "RTMP_MAX_PENDING_TLS_PER_ADDR" => {
            if let Some(v) = parse_per_addr_cap(val, "RTMP_MAX_PENDING_TLS_PER_ADDR") {
                config.rtmp_max_pending_tls_per_addr = v;
            }
        }
        "RTMP_IDLE_TIMEOUT_SECS" => {
            config.rtmp_idle_timeout_secs = parse_idle_timeout_secs(val);
        }
        "RTMP_MAX_REASSEMBLY_MB" => {
            config.rtmp_max_reassembly_mb = parse_mb(val, 32, 1, 256, key);
        }
        "RTMP_MAX_CACHE_MB" => {
            config.rtmp_max_cache_mb = parse_mb(val, 64, 1, 512, key);
        }
        "RTMP_MAX_RELAY_QUEUE_MB" => {
            config.rtmp_max_relay_queue_mb = parse_mb(val, 8, 1, 128, key);
        }
        "TLS_ENABLED" => match parse_bool(val) {
            Some(v) => config.tls_enabled = v,
            None => eprintln!(
                "Config: ignoring invalid TLS_ENABLED value '{val}' (expected 1/0/true/false/yes/no/on/off)"
            ),
        },
        "TLS_CERT_FILE" => config.tls_cert_file = val.to_string(),
        "TLS_KEY_FILE" => config.tls_key_file = val.to_string(),
        "RTMPS_BIND" => config.rtmps_bind = val.to_string(),
        "HTTP_BIND" => config.http_bind = val.to_string(),
        "HTTP_TRUSTED_PROXIES" => config.http_trusted_proxies = parse_ip_list(val),
        "HTTP_RATE_LIMIT_WINDOW_SECS" => {
            config.http_rate_limit_window_secs = parse_rate_limit_window_secs(val);
        }
        "HTTP_RATE_LIMIT_API" => {
            if let Some(v) = parse_rate_limit_count(val, 10_000, "HTTP_RATE_LIMIT_API") {
                config.http_rate_limit_api = v;
            }
        }
        "HTTP_RATE_LIMIT_STATS" => {
            if let Some(v) = parse_stats_rate_limit(val, "HTTP_RATE_LIMIT_STATS") {
                config.http_rate_limit_stats = v;
            }
        }
        "HTTP_RATE_LIMIT_DEFAULT" => {
            if let Some(v) = parse_rate_limit_count(val, 10_000, "HTTP_RATE_LIMIT_DEFAULT") {
                config.http_rate_limit_default = v;
            }
        }
        "HTTP_MAX_CONNECTIONS" => {
            if let Some(v) = parse_rate_limit_count(val, 65_536, key) {
                config.http_max_connections = v;
            }
        }
        "HTTP_MAX_BODY_BYTES" => config.http_max_body_bytes = parse_max_body_bytes(val),
        "LOG_LEVEL" => match val.parse::<i32>() {
            Ok(v) if (0..=3).contains(&v) => config.log_level = v,
            _ => eprintln!("Config: ignoring invalid LOG_LEVEL value '{val}' (expected 0-3)"),
        },
        "LOG_FILE" => config.log_file = val.to_string(),
        "PRIVACY_MODE" => match parse_bool(val) {
            Some(v) => config.privacy_mode = v,
            None => {
                eprintln!(
                    "Config: ignoring invalid PRIVACY_MODE value '{val}' (expected a boolean)"
                )
            }
        },
        "LOG_IP" => match crate::logger::IpDisplay::parse(val) {
            Some(v) => config.log_ip = Some(v),
            None => {
                eprintln!("Config: ignoring invalid LOG_IP value '{val}' (expected full, 24 or 16)")
            }
        },
        _ => {} // Unknown keys are silently ignored.
    }
}

/// Load config from a `.env` file, starting from defaults.
pub fn config_load(path: &str) -> Result<ServerConfig, String> {
    let mut config = ServerConfig::default();

    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("Cannot open config file: {path} ({e})"))?;

    for line in text.lines() {
        if let Some((key, val)) = parse_env_line(line) {
            apply_kv(&mut config, &key, &val);
        }
    }

    config.config_file = path.to_string();
    crate::log_info!("Config loaded from {path}");
    crate::log_debug!(
        "RTMP bind={}, HTTP bind={}",
        config.rtmp_bind,
        config.http_bind
    );

    #[cfg(feature = "cluster")]
    {
        // Parse file cluster keys without validating — env may disable cluster
        // or supply missing fields after `config_apply_env`.
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("Cannot open config file: {path} ({e})"))?;
        let mut map = std::collections::HashMap::new();
        for line in text.lines() {
            if let Some((k, v)) = parse_env_line(line) {
                map.insert(k, v);
            }
        }
        config.cluster =
            crate::cluster::ClusterConfig::load_file_only_from_kv(|k| map.get(k).cloned())?;
    }

    Ok(config)
}

/// Environment variables override config file values.
/// `LRTMP2_API_TOKEN` is read during server bootstrap (see `ServerApp::bootstrap`),
/// not here — it is persisted to the database on first startup when the DB is empty.
pub fn config_apply_env(config: &mut ServerConfig) -> Result<(), String> {
    config_apply_env_from(config, |key| std::env::var(key).ok())
}

fn config_apply_env_from<F>(config: &mut ServerConfig, mut get: F) -> Result<(), String>
where
    F: FnMut(&str) -> Option<String>,
{
    if let Some(v) = get("LRTMP2_RTMP_BIND")
        && !v.is_empty()
    {
        config.rtmp_bind = v;
    }

    if let Some(v) = get("LRTMP2_HTTP_BIND")
        && !v.is_empty()
    {
        config.http_bind = v;
    }

    if let Some(v) = get("LRTMP2_RTMP_MAX_CONNECTIONS")
        && !v.is_empty()
    {
        config.rtmp_max_conn = parse_max_connections(&v);
    }

    if let Some(v) = get("LRTMP2_RTMP_MAX_CONNECTIONS_PER_ADDR")
        && !v.is_empty()
        && let Some(cap) = parse_per_addr_cap(&v, "LRTMP2_RTMP_MAX_CONNECTIONS_PER_ADDR")
    {
        config.rtmp_max_connections_per_addr = cap;
    }

    if let Some(v) = get("LRTMP2_RTMP_MAX_PENDING_TLS_PER_ADDR")
        && !v.is_empty()
        && let Some(cap) = parse_per_addr_cap(&v, "LRTMP2_RTMP_MAX_PENDING_TLS_PER_ADDR")
    {
        config.rtmp_max_pending_tls_per_addr = cap;
    }

    if let Some(v) = get("LRTMP2_RTMP_IDLE_TIMEOUT_SECS")
        && !v.is_empty()
    {
        config.rtmp_idle_timeout_secs = parse_idle_timeout_secs(&v);
    }

    if let Some(v) = get("LRTMP2_RTMP_MAX_REASSEMBLY_MB")
        && !v.is_empty()
    {
        config.rtmp_max_reassembly_mb = parse_mb(&v, 32, 1, 256, "LRTMP2_RTMP_MAX_REASSEMBLY_MB");
    }

    if let Some(v) = get("LRTMP2_RTMP_MAX_CACHE_MB")
        && !v.is_empty()
    {
        config.rtmp_max_cache_mb = parse_mb(&v, 64, 1, 512, "LRTMP2_RTMP_MAX_CACHE_MB");
    }

    if let Some(v) = get("LRTMP2_RTMP_MAX_RELAY_QUEUE_MB")
        && !v.is_empty()
    {
        config.rtmp_max_relay_queue_mb = parse_mb(&v, 8, 1, 128, "LRTMP2_RTMP_MAX_RELAY_QUEUE_MB");
    }

    if let Some(v) = get("LRTMP2_TLS_ENABLED")
        && !v.is_empty()
    {
        match parse_bool(&v) {
            Some(b) => config.tls_enabled = b,
            None => crate::log_warn!(
                "Ignoring invalid LRTMP2_TLS_ENABLED value '{v}' (expected 1/0/true/false/yes/no/on/off)"
            ),
        }
    }

    if let Some(v) = get("LRTMP2_TLS_CERT_FILE")
        && !v.is_empty()
    {
        config.tls_cert_file = v;
    }

    if let Some(v) = get("LRTMP2_TLS_KEY_FILE")
        && !v.is_empty()
    {
        config.tls_key_file = v;
    }

    if let Some(v) = get("LRTMP2_RTMPS_BIND")
        && !v.is_empty()
    {
        config.rtmps_bind = v;
    }

    if let Some(v) = get("LRTMP2_HTTP_TRUSTED_PROXIES")
        && !v.is_empty()
    {
        config.http_trusted_proxies = parse_ip_list(&v);
    }

    if let Some(v) = get("LRTMP2_HTTP_RATE_LIMIT_WINDOW_SECS")
        && !v.is_empty()
    {
        config.http_rate_limit_window_secs = parse_rate_limit_window_secs(&v);
    }

    if let Some(v) = get("LRTMP2_HTTP_RATE_LIMIT_API")
        && !v.is_empty()
        && let Some(count) = parse_rate_limit_count(&v, 10_000, "LRTMP2_HTTP_RATE_LIMIT_API")
    {
        config.http_rate_limit_api = count;
    }

    if let Some(v) = get("LRTMP2_HTTP_RATE_LIMIT_STATS")
        && !v.is_empty()
        && let Some(count) = parse_stats_rate_limit(&v, "LRTMP2_HTTP_RATE_LIMIT_STATS")
    {
        config.http_rate_limit_stats = count;
    }

    if let Some(v) = get("LRTMP2_HTTP_RATE_LIMIT_DEFAULT")
        && !v.is_empty()
        && let Some(count) = parse_rate_limit_count(&v, 10_000, "LRTMP2_HTTP_RATE_LIMIT_DEFAULT")
    {
        config.http_rate_limit_default = count;
    }

    if let Some(v) = get("LRTMP2_HTTP_MAX_CONNECTIONS")
        && !v.is_empty()
    {
        apply_kv(config, "HTTP_MAX_CONNECTIONS", &v);
    }

    if let Some(v) = get("LRTMP2_HTTP_MAX_BODY_BYTES")
        && !v.is_empty()
    {
        config.http_max_body_bytes = parse_max_body_bytes(&v);
    }

    if let Some(v) = get("LRTMP2_LOG_LEVEL") {
        match v.parse::<i32>() {
            Ok(lvl) if (0..=3).contains(&lvl) => config.log_level = lvl,
            _ => crate::log_warn!("Ignoring invalid LRTMP2_LOG_LEVEL value '{v}' (expected 0-3)"),
        }
    }

    if let Some(v) = get("LRTMP2_LOG_IP")
        && !v.is_empty()
    {
        apply_kv(config, "LOG_IP", &v);
    }

    if let Some(v) = get("LRTMP2_PRIVACY_MODE")
        && !v.is_empty()
    {
        apply_kv(config, "PRIVACY_MODE", &v);
    }

    #[cfg(feature = "cluster")]
    {
        // Merge `LRTMP2_CLUSTER_*` process overrides into the already-loaded
        // file cluster block. Never rebuild from defaults — a lone
        // `LRTMP2_CLUSTER_BIND` must not wipe enabled/node_id/secret/join.
        let has_cluster_env = crate::cluster::config::CLUSTER_ENV_OVERRIDE_KEYS
            .iter()
            .any(|k| get(k).filter(|v| !v.is_empty()).is_some());
        if has_cluster_env {
            config
                .cluster
                .apply_env_overrides_from(|key| get(key))
                .map_err(|e| {
                    format!(
                        "Invalid cluster env config (CLUSTER_ENABLED requires valid settings): {e}"
                    )
                })?;
        }
        if config.cluster.enabled {
            config.cluster.validate()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn only_the_stats_rate_limit_can_be_turned_off() {
        let off = crate::rate_limit::RATE_LIMIT_OFF;
        let mut config = ServerConfig::default();
        apply_kv(&mut config, "HTTP_RATE_LIMIT_STATS", "Off");
        apply_kv(&mut config, "HTTP_RATE_LIMIT_API", "off");
        assert_eq!(config.http_rate_limit_stats, off);
        assert_eq!(config.http_rate_limit_api, 120);
        assert_eq!(parse_stats_rate_limit("500", "k"), Some(500));
    }

    #[test]
    fn http_connection_limit_and_log_ip_come_from_file_and_env() {
        use crate::logger::IpDisplay;

        let mut config = ServerConfig::default();
        assert_eq!(config.http_max_connections, 1024);
        assert_eq!(config.ip_display(), IpDisplay::Full);
        apply_kv(&mut config, "HTTP_MAX_CONNECTIONS", "64");
        apply_kv(&mut config, "LOG_IP", "24");
        apply_kv(&mut config, "LOG_IP", "half");
        assert_eq!(config.http_max_connections, 64);
        assert_eq!(config.ip_display(), IpDisplay::Net24);

        let env = HashMap::from([
            ("LRTMP2_HTTP_MAX_CONNECTIONS", "32"),
            ("LRTMP2_LOG_IP", "16"),
        ]);
        config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();
        assert_eq!(config.http_max_connections, 32);
        assert_eq!(config.ip_display(), IpDisplay::Net16);
    }

    #[test]
    fn privacy_mode_shortens_addresses_unless_log_ip_says_otherwise() {
        use crate::logger::IpDisplay;

        let load = |vars: &[(&str, &str)]| {
            let env: HashMap<_, _> = vars.iter().copied().collect();
            let mut config = ServerConfig::default();
            config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();
            config.ip_display()
        };
        assert_eq!(load(&[("LRTMP2_PRIVACY_MODE", "1")]), IpDisplay::Net24);
        assert_eq!(load(&[("LRTMP2_PRIVACY_MODE", "often")]), IpDisplay::Full);
        assert_eq!(
            load(&[("LRTMP2_PRIVACY_MODE", "1"), ("LRTMP2_LOG_IP", "full")]),
            IpDisplay::Full
        );
    }

    #[test]
    fn defaults() {
        let config = ServerConfig::default();
        assert_eq!(config.rtmp_bind, "0.0.0.0:1935");
        assert_eq!(config.http_bind, "0.0.0.0:8080");
        assert_eq!(config.rtmp_max_conn, 100);
        assert_eq!(config.rtmp_max_connections_per_addr, i32::MAX);
        assert_eq!(config.rtmp_max_pending_tls_per_addr, i32::MAX);
        assert_eq!(config.rtmp_idle_timeout_secs, 30);
        assert_eq!(config.rtmp_max_reassembly_mb, 32);
        assert_eq!(config.rtmp_max_cache_mb, 64);
        assert_eq!(config.rtmp_max_relay_queue_mb, 8);
        assert_eq!(config.log_level, 2);
        assert!(!config.tls_enabled);
        assert!(config.tls_cert_file.is_empty());
        assert!(config.tls_key_file.is_empty());
        assert_eq!(config.rtmps_bind, "0.0.0.0:1936");
        assert!(config.http_trusted_proxies.is_empty());
        assert_eq!(config.http_rate_limit_window_secs, 60);
        assert_eq!(config.http_rate_limit_api, 120);
        assert_eq!(config.http_rate_limit_stats, 300);
        assert_eq!(config.http_rate_limit_default, 60);
        assert_eq!(config.http_max_body_bytes, 64 * 1024);
    }

    #[test]
    fn load_from_env_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".env");
        std::fs::write(
            &path,
            "# test config\n\
             RTMP_BIND=127.0.0.1:1936\n\
             RTMP_MAX_CONNECTIONS=50\n\
             RTMP_MAX_CONNECTIONS_PER_ADDR=7\n\
             RTMP_MAX_PENDING_TLS_PER_ADDR=9\n\
             RTMP_MAX_REASSEMBLY_MB=16\n\
             RTMP_MAX_CACHE_MB=32\n\
             RTMP_MAX_RELAY_QUEUE_MB=4\n\
             TLS_ENABLED=true\n\
             TLS_CERT_FILE=/etc/ssl/cert.pem\n\
             TLS_KEY_FILE=/etc/ssl/key.pem\n\
             RTMPS_BIND=127.0.0.1:1937\n\
             HTTP_BIND=127.0.0.1:8081\n\
             HTTP_TRUSTED_PROXIES=127.0.0.1,10.0.0.1\n\
             HTTP_RATE_LIMIT_WINDOW_SECS=30\n\
             HTTP_RATE_LIMIT_API=200\n\
             HTTP_RATE_LIMIT_STATS=60\n\
             HTTP_RATE_LIMIT_DEFAULT=90\n\
             HTTP_MAX_BODY_BYTES=32768\n\
             LOG_LEVEL=3\n",
        )
        .unwrap();

        let config = config_load(path.to_str().unwrap()).expect("config_load");
        assert_eq!(config.rtmp_bind, "127.0.0.1:1936");
        assert_eq!(config.rtmp_max_conn, 50);
        assert_eq!(config.rtmp_max_connections_per_addr, 7);
        assert_eq!(config.rtmp_max_pending_tls_per_addr, 9);
        assert_eq!(config.rtmp_max_reassembly_mb, 16);
        assert_eq!(config.rtmp_max_cache_mb, 32);
        assert_eq!(config.rtmp_max_relay_queue_mb, 4);
        assert_eq!(config.http_bind, "127.0.0.1:8081");
        assert!(
            config.api_token.is_empty(),
            "api_token must not be set from config file"
        );
        assert_eq!(config.log_level, 3);
        assert!(config.tls_enabled);
        assert_eq!(config.tls_cert_file, "/etc/ssl/cert.pem");
        assert_eq!(config.tls_key_file, "/etc/ssl/key.pem");
        assert_eq!(config.rtmps_bind, "127.0.0.1:1937");
        assert_eq!(config.http_trusted_proxies.len(), 2);
        assert_eq!(config.http_rate_limit_window_secs, 30);
        assert_eq!(config.http_rate_limit_api, 200);
        assert_eq!(config.http_rate_limit_stats, 60);
        assert_eq!(config.http_rate_limit_default, 90);
        assert_eq!(config.http_max_body_bytes, 32768);
    }

    #[test]
    fn api_token_ignored_in_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".env");
        std::fs::write(&path, "API_TOKEN=should-be-ignored\n").unwrap();
        let config = config_load(path.to_str().unwrap()).unwrap();
        assert!(
            config.api_token.is_empty(),
            "API_TOKEN in config file must be ignored"
        );
    }

    #[test]
    fn load_missing_file_fails() {
        assert!(config_load("/nonexistent/path.env").is_err());
    }

    #[test]
    fn parse_env_line_handles_comments_and_blanks() {
        assert!(parse_env_line("").is_none());
        assert!(parse_env_line("  ").is_none());
        assert!(parse_env_line("# a comment").is_none());
        assert_eq!(
            parse_env_line("KEY=value"),
            Some(("KEY".to_string(), "value".to_string()))
        );
        assert_eq!(
            parse_env_line(r#"KEY="quoted""#),
            Some(("KEY".to_string(), "quoted".to_string()))
        );
        assert_eq!(
            parse_env_line("KEY=val=with=equals"),
            Some(("KEY".to_string(), "val=with=equals".to_string()))
        );
        // Single-char quote edge cases must not panic.
        assert_eq!(
            parse_env_line(r#"KEY=""#),
            Some(("KEY".to_string(), "\"".to_string()))
        );
        assert_eq!(
            parse_env_line("KEY='"),
            Some(("KEY".to_string(), "'".to_string()))
        );
    }

    #[test]
    fn env_overrides_tls() {
        let env = HashMap::from([
            ("LRTMP2_TLS_ENABLED", "1"),
            ("LRTMP2_TLS_CERT_FILE", "/env/cert.pem"),
            ("LRTMP2_TLS_KEY_FILE", "/env/key.pem"),
            ("LRTMP2_RTMPS_BIND", "0.0.0.0:9443"),
        ]);

        let mut config = ServerConfig::default();
        config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();

        assert!(config.tls_enabled);
        assert_eq!(config.tls_cert_file, "/env/cert.pem");
        assert_eq!(config.tls_key_file, "/env/key.pem");
        assert_eq!(config.rtmps_bind, "0.0.0.0:9443");

        let env = HashMap::from([("LRTMP2_TLS_ENABLED", "yesplease")]);
        let mut config = ServerConfig {
            tls_enabled: true,
            ..Default::default()
        };
        config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();
        assert!(
            config.tls_enabled,
            "invalid value should leave TLS unchanged"
        );
    }

    #[test]
    fn max_connections_are_clamped() {
        assert_eq!(parse_max_connections("0"), 1);
        assert_eq!(parse_max_connections("99999"), 10_000);
    }

    #[test]
    fn per_addr_cap_rejects_non_positive() {
        assert_eq!(parse_per_addr_cap("5", "TEST_KEY"), Some(5));
        // A non-positive value is the documented "no per-IP cap" spelling.
        assert_eq!(parse_per_addr_cap("0", "TEST_KEY"), Some(i32::MAX));
        assert_eq!(parse_per_addr_cap("-1", "TEST_KEY"), Some(i32::MAX));
        // A malformed value must not widen (or narrow) the configured cap.
        assert_eq!(parse_per_addr_cap("not-a-number", "TEST_KEY"), None);
    }

    #[test]
    fn invalid_env_overrides_keep_the_configured_limits() {
        let env = HashMap::from([
            ("LRTMP2_RTMP_MAX_CONNECTIONS_PER_ADDR", "not-a-number"),
            ("LRTMP2_HTTP_RATE_LIMIT_DEFAULT", "not-a-number"),
        ]);
        let mut config = ServerConfig {
            rtmp_max_connections_per_addr: 5,
            http_rate_limit_default: 0,
            ..ServerConfig::default()
        };
        config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();
        assert_eq!(config.rtmp_max_connections_per_addr, 5);
        assert_eq!(config.http_rate_limit_default, 0);
    }

    #[test]
    fn env_overrides_rtmp_max_connections_per_addr() {
        let env = HashMap::from([
            ("LRTMP2_RTMP_MAX_CONNECTIONS_PER_ADDR", "8"),
            ("LRTMP2_RTMP_MAX_PENDING_TLS_PER_ADDR", "6"),
        ]);
        let mut config = ServerConfig::default();
        config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();
        assert_eq!(config.rtmp_max_connections_per_addr, 8);
        assert_eq!(config.rtmp_max_pending_tls_per_addr, 6);
    }

    #[test]
    fn idle_timeout_secs_are_clamped_and_invalid_falls_back_to_default() {
        assert_eq!(parse_idle_timeout_secs("0"), 5);
        assert_eq!(parse_idle_timeout_secs("4"), 5);
        assert_eq!(parse_idle_timeout_secs("5"), 5);
        assert_eq!(parse_idle_timeout_secs("30"), 30);
        assert_eq!(parse_idle_timeout_secs("600"), 600);
        assert_eq!(parse_idle_timeout_secs("601"), 600);
        assert_eq!(parse_idle_timeout_secs("not-a-number"), 30);
    }

    #[test]
    fn port_helpers_parse_bind_strings() {
        let config = ServerConfig {
            rtmp_bind: "0.0.0.0:1935".to_string(),
            rtmps_bind: "0.0.0.0:1936".to_string(),
            ..Default::default()
        };
        assert_eq!(config.rtmp_port(), 1935);
        assert_eq!(config.rtmps_port(), 1936);
    }

    #[test]
    fn port_of_handles_bracketed_ipv6() {
        assert_eq!(port_of("[::1]:1935", 9999), 1935);
        assert_eq!(port_of("[2001:db8::1]:8080", 9999), 8080);
        // Portless bracketed IPv6 must not misparse the literal's own colons
        // as a "host:port" split — there is no explicit port, so this binds
        // (and must report) the default, just like split_host_port.
        assert_eq!(port_of("[::1]", 9999), 9999);
        assert_eq!(port_of("not-a-bind", 9999), 9999);
    }

    #[test]
    fn port_of_falls_back_to_default_for_bare_unbracketed_ipv6() {
        // Matches librtmp2::net::split_host_port: an unbracketed literal with
        // 2+ colons is a bare IPv6 host with no port of its own, not
        // "host:port". Naively splitting on the last ':' would misparse the
        // literal's final hextet ("1") as the port. No explicit port means
        // the default is what actually gets bound.
        assert_eq!(port_of("::1", 9999), 9999);
        assert_eq!(port_of("fe80::1", 9999), 9999);
        assert_eq!(port_of("2001:db8::1", 9999), 9999);
    }

    #[test]
    fn port_of_falls_back_to_default_for_host_only_bind() {
        // RTMP_BIND=127.0.0.1 (no port) still binds the default RTMP port —
        // the health endpoint must report that, not 0.
        assert_eq!(port_of("127.0.0.1", 1935), 1935);
        assert_eq!(port_of("my-host.example.com", 1936), 1936);
    }

    #[test]
    fn env_overrides_http_rate_limits_and_body_size() {
        let env = HashMap::from([
            ("LRTMP2_HTTP_RATE_LIMIT_WINDOW_SECS", "120"),
            ("LRTMP2_HTTP_RATE_LIMIT_API", "50"),
            ("LRTMP2_HTTP_RATE_LIMIT_STATS", "15"),
            ("LRTMP2_HTTP_RATE_LIMIT_DEFAULT", "25"),
            ("LRTMP2_HTTP_MAX_BODY_BYTES", "2048"),
        ]);

        let mut config = ServerConfig::default();
        config_apply_env_from(&mut config, |key| env.get(key).map(|v| v.to_string())).unwrap();

        assert_eq!(config.http_rate_limit_window_secs, 120);
        assert_eq!(config.http_rate_limit_api, 50);
        assert_eq!(config.http_rate_limit_stats, 15);
        assert_eq!(config.http_rate_limit_default, 25);
        assert_eq!(config.http_max_body_bytes, 2048);
    }

    #[test]
    fn set_bind_port_preserves_localhost_host() {
        assert_eq!(set_bind_port("127.0.0.1:1935", 1936), "127.0.0.1:1936");
        assert_eq!(set_bind_port("127.0.0.1:8080", 8081), "127.0.0.1:8081");
    }

    #[test]
    fn set_bind_port_preserves_wildcard_and_ipv6_hosts() {
        assert_eq!(set_bind_port("0.0.0.0:1935", 1936), "0.0.0.0:1936");
        assert_eq!(set_bind_port("[::1]:1935", 1936), "[::1]:1936");
        assert_eq!(set_bind_port("::1", 1936), "[::1]:1936");
        assert_eq!(set_bind_port("127.0.0.1", 1935), "127.0.0.1:1935");
    }

    #[test]
    fn parse_max_body_bytes_clamps_and_invalid_falls_back() {
        assert_eq!(parse_max_body_bytes("500"), 1024);
        assert_eq!(parse_max_body_bytes("99999999"), 16 * 1024 * 1024);
        assert_eq!(parse_max_body_bytes("bad"), 64 * 1024);
    }
}
