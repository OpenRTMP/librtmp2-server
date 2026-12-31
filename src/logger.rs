//! Simple level-filtered logging to stderr or a file.

use parking_lot::Mutex;
use std::borrow::Cow;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddrV4};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Level {
    Error = 0,
    Warn = 1,
    Info = 2,
    Debug = 3,
}

/// How much of an IP address log lines show (`LOG_IP`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum IpDisplay {
    /// `203.0.113.7`
    Full = 0,
    /// `203.0.113.0`, IPv6 cut to its /48
    Net24 = 1,
    /// `203.0.0.0`, IPv6 cut to its /32
    Net16 = 2,
}

impl IpDisplay {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "full" => Some(IpDisplay::Full),
            "24" | "/24" => Some(IpDisplay::Net24),
            "16" | "/16" => Some(IpDisplay::Net16),
            _ => None,
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            0 => IpDisplay::Full,
            1 => IpDisplay::Net24,
            _ => IpDisplay::Net16,
        }
    }

    /// Loopback and wildcard addresses identify nobody and stay readable.
    fn shorten(self, ip: IpAddr) -> IpAddr {
        let ip = ip.to_canonical();
        let (v4_bits, v6_bits) = match self {
            IpDisplay::Full => return ip,
            IpDisplay::Net24 => (24, 48),
            IpDisplay::Net16 => (16, 32),
        };
        if ip.is_loopback() || ip.is_unspecified() {
            return ip;
        }
        match ip {
            IpAddr::V4(v4) => {
                Ipv4Addr::from_bits(v4.to_bits() & (u32::MAX << (32 - v4_bits))).into()
            }
            IpAddr::V6(v6) => {
                Ipv6Addr::from_bits(v6.to_bits() & (u128::MAX << (128 - v6_bits))).into()
            }
        }
    }
}

static IP_DISPLAY: AtomicU8 = AtomicU8::new(IpDisplay::Full as u8);

pub fn set_ip_display(display: IpDisplay) {
    IP_DISPLAY.store(display as u8, Ordering::Relaxed);
}

/// Shorten every IP address in a log line. Working on the finished line also
/// covers the lines that librtmp2 formats itself.
fn shorten_ips(msg: &str, display: IpDisplay) -> Cow<'_, str> {
    if display == IpDisplay::Full {
        return Cow::Borrowed(msg);
    }
    let is_ip_char = |c: char| c.is_ascii_hexdigit() || c == '.' || c == ':';
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(start) = rest.find(is_ip_char) {
        out.push_str(&rest[..start]);
        rest = &rest[start..];
        let end = rest.find(|c| !is_ip_char(c)).unwrap_or(rest.len());
        let (token, tail) = rest.split_at(end);
        out.push_str(&shorten_token(token, display).unwrap_or_else(|| token.to_string()));
        rest = tail;
    }
    out.push_str(rest);
    Cow::Owned(out)
}

/// `token` with its address shortened, or `None` if it holds no address.
fn shorten_token(token: &str, display: IpDisplay) -> Option<String> {
    // Punctuation that belongs to the sentence: "from 203.0.113.7: closed".
    // An address itself ends in at most two such characters ("2001:db8::").
    let bare = token.trim_end_matches(['.', ':']).len();
    (bare..=token.len().min(bare + 2)).rev().find_map(|end| {
        let (address, punctuation) = token.split_at(end);
        let shortened = shorten_address(address, display)?;
        Some(format!("{shortened}{punctuation}"))
    })
}

/// `address` (an IP address, or IPv4 with a port) shortened.
fn shorten_address(address: &str, display: IpDisplay) -> Option<String> {
    if let Ok(ip) = address.parse::<IpAddr>() {
        return Some(display.shorten(ip).to_string());
    }
    let addr = address.parse::<SocketAddrV4>().ok()?;
    let ip = display.shorten((*addr.ip()).into());
    Some(format!("{ip}:{}", addr.port()))
}

static LEVEL: AtomicU8 = AtomicU8::new(Level::Info as u8);
static FILE: Mutex<Option<LogFile>> = Mutex::new(None);
/// Bumped on every `init()` so a stale background flusher thread from a
/// prior `init()` call knows to exit instead of racing a newer one.
static GENERATION: AtomicU64 = AtomicU64::new(0);

/// Info/Debug lines are buffered and flushed at most this often, so
/// high-frequency access logs don't force a write syscall per line. Error/Warn
/// lines are always flushed immediately since they're rare and operators
/// rely on seeing them right away, including right before a crash.
const FLUSH_INTERVAL: Duration = Duration::from_millis(200);

struct LogFile {
    // `File` has no internal buffer, so wrap it in `BufWriter` — otherwise
    // every `write_all` is its own syscall regardless of how often `flush`
    // is called, defeating the point of throttling flushes.
    file: BufWriter<std::fs::File>,
    last_flush: Instant,
}

/// Open the configured log path for append. On Unix, `O_NOFOLLOW` blocks a
/// local attacker from planting a symlink at `LOG_FILE` to append server log
/// lines into another file (e.g. the SQLite database in the same directory).
#[cfg(unix)]
fn open_log_file(file_path: &str) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    OpenOptions::new()
        .create(true)
        .append(true)
        // The log holds client addresses: not for every local user. The group
        // may read it, for log collectors.
        .mode(0o640)
        .custom_flags(libc::O_NOFOLLOW)
        .open(file_path)
}

#[cfg(not(unix))]
fn open_log_file(file_path: &str) -> std::io::Result<std::fs::File> {
    OpenOptions::new().create(true).append(true).open(file_path)
}

pub fn init(level: i32, file_path: &str) {
    LEVEL.store(level.clamp(0, 3) as u8, Ordering::Relaxed);
    if !file_path.is_empty() {
        match open_log_file(file_path) {
            Ok(file) => {
                *FILE.lock() = Some(LogFile {
                    file: BufWriter::new(file),
                    last_flush: Instant::now(),
                });
                let my_generation = GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
                std::thread::spawn(move || {
                    loop {
                        std::thread::sleep(FLUSH_INTERVAL);
                        if GENERATION.load(Ordering::SeqCst) != my_generation {
                            return;
                        }
                        let mut guard = FILE.lock();
                        match guard.as_mut() {
                            Some(lf) => {
                                let _ = lf.file.flush();
                            }
                            None => return,
                        }
                    }
                });
            }
            Err(e) => eprintln!("WARN  failed to open log file '{file_path}': {e}"),
        }
    }
}

/// Route librtmp2's protocol-layer log lines (handshake, connect, close
/// reasons) into this logger at the same level filter. Without this the
/// library writes to stderr on its own, bypassing `LOG_FILE`, and its debug
/// lines are never enabled.
pub fn bridge_librtmp2() {
    use librtmp2::log::LogLevel;
    let lib_level = match Level::from_u8(LEVEL.load(Ordering::Relaxed)) {
        Level::Error => LogLevel::Error,
        Level::Warn => LogLevel::Warn,
        Level::Info => LogLevel::Info,
        Level::Debug => LogLevel::Debug,
    };
    librtmp2::log::set_level(lib_level);
    librtmp2::log::set_callback(forward_librtmp2_line, std::ptr::null_mut());
}

fn forward_librtmp2_line(level: librtmp2::log::LogLevel, msg: &str, _userdata: *mut u8) {
    let (level, line) = librtmp2_line(level, msg);
    log(level, &line);
}

/// Map a librtmp2 log line to this logger's level and message text.
fn librtmp2_line(level: librtmp2::log::LogLevel, msg: &str) -> (Level, String) {
    use librtmp2::log::LogLevel;
    let level = match level {
        LogLevel::Error => Level::Error,
        LogLevel::Warn => Level::Warn,
        LogLevel::Info => Level::Info,
        LogLevel::Debug => Level::Debug,
    };
    (level, format!("librtmp2: {}", strip_librtmp2_level(msg)))
}

/// librtmp2 formats lines as `[LEVEL] file:line: message`; this logger
/// prints its own level, so drop the library's.
fn strip_librtmp2_level(msg: &str) -> &str {
    msg.strip_prefix('[')
        .and_then(|rest| rest.split_once("] "))
        .map_or(msg, |(_, body)| body)
}

impl Level {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Level::Error,
            1 => Level::Warn,
            2 => Level::Info,
            _ => Level::Debug,
        }
    }
}

pub fn close() {
    let mut guard = FILE.lock();
    if let Some(lf) = guard.as_mut() {
        let _ = lf.file.flush();
    }
    *guard = None;
}

/// Escapes all control characters (newlines, carriage returns, ANSI escape
/// sequences, etc.) so that untrusted input (e.g. the RTMP `app`/stream name
/// from an unauthenticated peer) cannot forge fake log lines or inject
/// terminal escape sequences into a log file tailed/cat'd to a terminal.
fn sanitize_for_log(msg: &str) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(msg.len());
    for c in msg.chars() {
        if c.is_control() {
            let _ = write!(out, "\\x{:02x}", c as u32);
        } else {
            out.push(c);
        }
    }
    out
}

fn write_line(level: Level, prefix: &str, msg: &str) {
    let now = jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S");
    let display = IpDisplay::from_u8(IP_DISPLAY.load(Ordering::Relaxed));
    let safe_msg = sanitize_for_log(&shorten_ips(msg, display));
    let line = format!("[{now}] {prefix} {safe_msg}\n");
    let mut guard = FILE.lock();
    if let Some(lf) = guard.as_mut() {
        let _ = lf.file.write_all(line.as_bytes());
        if level <= Level::Warn || lf.last_flush.elapsed() >= FLUSH_INTERVAL {
            let _ = lf.file.flush();
            lf.last_flush = Instant::now();
        }
    } else {
        drop(guard);
        let _ = std::io::stderr().write_all(line.as_bytes());
        let _ = std::io::stderr().flush();
    }
}

pub fn enabled(level: Level) -> bool {
    (level as u8) <= LEVEL.load(Ordering::Relaxed)
}

pub fn log(level: Level, msg: &str) {
    if !enabled(level) {
        return;
    }
    let prefix = match level {
        Level::Error => "ERROR",
        Level::Warn => "WARN ",
        Level::Info => "INFO ",
        Level::Debug => "DEBUG",
    };
    write_line(level, prefix, msg);
}

#[macro_export]
macro_rules! log_error {
    ($($arg:tt)*) => {
        if $crate::logger::enabled($crate::logger::Level::Error) {
            $crate::logger::log($crate::logger::Level::Error, &format!($($arg)*));
        }
    };
}
#[macro_export]
macro_rules! log_warn {
    ($($arg:tt)*) => {
        if $crate::logger::enabled($crate::logger::Level::Warn) {
            $crate::logger::log($crate::logger::Level::Warn, &format!($($arg)*));
        }
    };
}
#[macro_export]
macro_rules! log_info {
    ($($arg:tt)*) => {
        if $crate::logger::enabled($crate::logger::Level::Info) {
            $crate::logger::log($crate::logger::Level::Info, &format!($($arg)*));
        }
    };
}
#[macro_export]
macro_rules! log_debug {
    ($($arg:tt)*) => {
        if $crate::logger::enabled($crate::logger::Level::Debug) {
            $crate::logger::log($crate::logger::Level::Debug, &format!($($arg)*));
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn level_from_u8_matches_the_config_scale() {
        assert_eq!(Level::from_u8(0), Level::Error);
        assert_eq!(Level::from_u8(1), Level::Warn);
        assert_eq!(Level::from_u8(2), Level::Info);
        assert_eq!(Level::from_u8(3), Level::Debug);
        assert_eq!(Level::from_u8(9), Level::Debug);
    }

    #[test]
    fn librtmp2_lines_keep_their_level_and_lose_the_library_prefix() {
        use librtmp2::log::LogLevel;
        for (lib, ours) in [
            (LogLevel::Error, Level::Error),
            (LogLevel::Warn, Level::Warn),
            (LogLevel::Info, Level::Info),
            (LogLevel::Debug, Level::Debug),
        ] {
            assert_eq!(
                librtmp2_line(lib, "[INFO] conn.rs:1: forwarded"),
                (ours, "librtmp2: conn.rs:1: forwarded".to_string())
            );
        }
    }

    #[test]
    fn bridge_routes_library_lines_through_the_callback() {
        use librtmp2::log::LogLevel;
        bridge_librtmp2();
        // Exercise both entry points; the mapping itself is asserted above.
        forward_librtmp2_line(
            LogLevel::Debug,
            "[DEBUG] conn.rs:1: forwarded",
            std::ptr::null_mut(),
        );
        librtmp2::log::log(LogLevel::Warn, file!(), line!(), format_args!("bridged"));
    }

    #[test]
    fn librtmp2_level_prefix_is_stripped() {
        assert_eq!(
            strip_librtmp2_level("[WARN] conn.rs:12: RTMP conn 1 [1.2.3.4:5]: closed"),
            "conn.rs:12: RTMP conn 1 [1.2.3.4:5]: closed"
        );
        assert_eq!(strip_librtmp2_level("no prefix"), "no prefix");
    }

    #[test]
    fn sanitize_escapes_newlines_and_carriage_returns() {
        assert_eq!(sanitize_for_log("a\nb\rc"), "a\\x0ab\\x0dc");
    }

    #[test]
    fn sanitize_escapes_ansi_escape_sequences() {
        // A crafted `app` name could otherwise inject terminal control
        // sequences (e.g. to hide/rewrite prior log output) into a log file
        // that an operator tails with a real terminal.
        let malicious = "app\x1b[31mFAKE ERROR\x1b[0m";
        let safe = sanitize_for_log(malicious);
        assert!(!safe.contains('\x1b'));
        assert!(safe.contains("\\x1b"));
    }

    #[test]
    fn sanitize_leaves_normal_text_and_utf8_untouched() {
        let msg = "stream 'café' app='live'";
        assert_eq!(sanitize_for_log(msg), msg);
    }

    #[cfg(unix)]
    #[test]
    fn init_rejects_symlink_log_file() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.log");
        let link = dir.path().join("link.log");
        std::fs::write(&real, b"seed\n").unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();

        init(3, link.to_str().unwrap());
        assert!(
            FILE.lock().is_none(),
            "symlinked LOG_FILE must not be opened for append"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_new_log_file_is_not_world_readable() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.log");
        let file = open_log_file(path.to_str().unwrap()).unwrap();
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o007, 0);
    }

    #[test]
    fn ip_addresses_are_shortened_in_every_notation() {
        for (line, net24, net16) in [
            (
                "RTMP conn 1 [100.100.100.6:5000]: closed",
                "RTMP conn 1 [100.100.100.0:5000]: closed",
                "RTMP conn 1 [100.100.0.0:5000]: closed",
            ),
            (
                "from 100.100.100.6: refused, was 100.100.100.7.",
                "from 100.100.100.0: refused, was 100.100.100.0.",
                "from 100.100.0.0: refused, was 100.100.0.0.",
            ),
            (
                "peer=[2001:db8:1:2::9]:443",
                "peer=[2001:db8:1::]:443",
                "peer=[2001:db8::]:443",
            ),
            (
                "from ::ffff:100.100.100.6",
                "from 100.100.100.0",
                "from 100.100.0.0",
            ),
        ] {
            assert_eq!(shorten_ips(line, IpDisplay::Full), line);
            assert_eq!(shorten_ips(line, IpDisplay::Net24), net24);
            assert_eq!(shorten_ips(line, IpDisplay::Net16), net16);
        }
    }

    #[test]
    fn text_without_client_addresses_stays_unchanged() {
        for line in [
            "librtmp2-server v0.10.0 — HTTP: 0.0.0.0:8080",
            "from 127.0.0.1:4000 after 1500 ms",
            "conn.rs:12: café feed: abc.def at 12:34:56",
            "HTTP: GET /health from ::1 → 200",
        ] {
            assert_eq!(shorten_ips(line, IpDisplay::Net16), line);
        }
    }

    #[test]
    fn punctuation_after_an_address_is_kept_in_any_length() {
        assert_eq!(
            shorten_ips("2001:db8:1:::", IpDisplay::Net16),
            "2001:db8:::"
        );
        let dots = ".".repeat(200_000);
        assert_eq!(shorten_ips(&dots, IpDisplay::Net16), dots);
        assert_eq!(
            shorten_ips(&format!("100.100.100.6{dots}"), IpDisplay::Net16),
            format!("100.100.0.0{dots}")
        );
    }

    #[test]
    fn ip_display_parses_its_documented_values() {
        assert_eq!(IpDisplay::parse("full"), Some(IpDisplay::Full));
        assert_eq!(IpDisplay::parse(" 24 "), Some(IpDisplay::Net24));
        assert_eq!(IpDisplay::parse("/16"), Some(IpDisplay::Net16));
        assert_eq!(IpDisplay::parse("8"), None);
    }
}
