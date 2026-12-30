//! Integration seam between the RTMP protocol layer and the SQLite-backed
//! server state.
//!
//! `librtmp2` provides the RTMP protocol implementation. This module defines
//! the server-side callback contract — [`RtmpEventHandler`] — plus
//! [`DbRtmpBridge`], the DB-backed implementation that validates publish/play
//! keys, tracks per-connection publisher/player rows, updates publisher stats,
//! and deactivates rows on disconnect.
//!
//! `src/server.rs` drives this bridge from the integrated `librtmp2` server poll
//! loop. The current integration forwards connection lifecycle and publish/play
//! state into this bridge, and uses frame metadata for stats updates.

#![allow(dead_code)]

use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::db::{Db, DbLookup, Player, Publisher};
use crate::keygen::{self, PREFIX_PLAY_KEY, PREFIX_PUBLISH_KEY};
use crate::state::StateCoordinator;

const RTMP_AUTH_FAILURE_WINDOW: Duration = Duration::from_secs(60);
const RTMP_AUTH_MAX_FAILURES: usize = 10;
/// Cap tracked auth-failure buckets so a scan from many distinct IPs cannot
/// grow `auth_failures` without bound, mirroring `rate_limit::MAX_TRACKED_KEYS`.
const MAX_TRACKED_AUTH_FAILURE_KEYS: usize = 10_000;
/// How often a publisher/player deactivation that failed on connection close
/// is retried.
const DEACTIVATION_RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// How many pending deactivations one poll cycle retries. Every retry is a
/// blocking database write, so draining the whole queue in one cycle can
/// stall the RTMP poll loop for seconds; the rows left in the queue are
/// retried by the next cycle.
const MAX_PENDING_DEACTIVATION_BATCH: usize = 4;

/// Test-only callback used by
/// [`DbRtmpBridge::release_player_if_id`]'s regression test to replace the
/// connection's player between its deactivation write and its still-current
/// check.
#[cfg(all(test, feature = "cluster"))]
type PlayerReleaseHook = Box<dyn Fn(&DbRtmpBridge, ConnId) + Send + Sync + 'static>;

/// Classifies publish/play auth rejections for logging and rate limiting.
/// `Credential` and `RecognizedKey` both consume the per-IP auth-failure
/// budget so a remote peer cannot probe whether a key exists by observing
/// whether their attempt counted toward the limit (valid keys rejected
/// because the stream is disabled, pending delete, or already has a
/// publisher/player must not bypass the limiter). `Operational` is reserved
/// for internal failures that do not confirm key validity (keygen/DB errors).
/// `StreamBusy` is a valid publish key whose stream could not be taken over
/// (another cluster node owns it, for example). It does not count: an encoder
/// retrying after a network drop would otherwise lock itself out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthFailureKind {
    Credential,
    RecognizedKey,
    StreamBusy,
    Operational,
}

impl AuthFailureKind {
    fn consumes_auth_budget(self) -> bool {
        matches!(self, Self::Credential | Self::RecognizedKey)
    }
}

/// Opaque per-connection identifier assigned by the RTMP layer. The original
/// C code keyed connection state off the `lrtmp2_conn_t*` pointer; any stable,
/// unique handle works here.
pub type ConnId = u64;

/// Stream metadata polled from a publisher `Conn` (onMetaData + codec detection).
#[derive(Debug, Clone, Copy, Default)]
pub struct PublisherStreamMetadata {
    pub video_width: Option<u32>,
    pub video_height: Option<u32>,
    pub framerate: Option<f64>,
    pub audio_sample_rate: Option<u32>,
    pub audio_channels: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Video,
    Audio,
}

#[derive(Debug, Clone)]
pub struct FrameInfo {
    pub kind: FrameKind,
    pub timestamp: u32,
    pub size: u32,
    /// Codec string, e.g. "avc1", "hvc1", "mp4a".
    pub codec: String,
}

/// Callback contract used by the RTMP server integration. Mirrors librtmp2's
/// `on_connect` / `on_publish` / `authorize_play` / `on_frame` / `on_close` hook shape.
pub trait RtmpEventHandler: Send + Sync {
    /// Called immediately after a new TCP connection is accepted.
    fn on_connect(&self, conn: ConnId, remote_addr: &str);
    /// Atomically authorize a publish (DB slot + per-connection state).
    /// Called from the RTMP publish callback before media relay is enabled.
    #[allow(clippy::result_unit_err)]
    fn authorize_publish(&self, conn: ConnId, app: &str, stream_key: &str) -> Result<(), ()>;
    /// Atomically authorize a play (DB slot + per-connection state).
    /// Called from the RTMP play callback before `Play.Start` is sent.
    #[allow(clippy::result_unit_err)]
    fn authorize_play(&self, conn: ConnId, app: &str, stream_key: &str) -> Result<(), ()>;
    /// Optional per-frame hook for debug logging; always accepts media.
    fn on_frame(&self, conn: ConnId, frame: &FrameInfo) -> bool;
    /// Called when the connection is closed (cleanly or by error).
    fn on_close(&self, conn: ConnId);
}

#[derive(Default)]
struct ConnState {
    /// Full `IP:port` / `[IPv6]:port` peer address as accepted (for logs).
    remote_addr: String,
    /// Client IP (no port) this connection was accepted from, used to key
    /// auth-failure rate limiting by a stable identity instead of `ConnId`.
    remote_ip: String,
    publisher: Option<Publisher>,
    player: Option<Player>,
    /// Configured play-key row id for the active viewer session.
    viewer_id: String,
    /// DB stream id for the published stream, set in on_publish.
    pub stream_id: String,
    /// Timestamp of the last publisher stats flush to the DB.
    publisher_last_stats_at: Option<Instant>,
    /// Raw connection byte counter at the start of the current publisher session.
    publisher_bytes_base: u64,
    /// Publisher session-local bytes snapshot at the last stats flush.
    publisher_bytes_at_last_stats: u64,
    /// Rebase the next publisher stats update after replacing publisher state.
    publisher_stats_reset_pending: bool,
    /// Timestamp of the last player stats flush to the DB.
    player_last_stats_at: Option<Instant>,
    /// Raw connection byte counter at the start of the current player session.
    player_bytes_base: u64,
    /// Player session-local bytes snapshot at the last stats flush.
    player_bytes_at_last_stats: u64,
    /// Rebase the next player stats update after replacing player state.
    player_stats_reset_pending: bool,
    /// Timestamp of the last RTT flush to the DB.
    last_rtt_at: Option<Instant>,
    /// When the connection was first seen (for the close log line).
    connected_at: Option<Instant>,
    /// When the poll loop saw the connection close. `on_close` may run later
    /// on the auth worker, so the logged lifetime is measured up to here.
    closed_at: Option<Instant>,
}

/// A publisher/player row whose `active=1` deactivation write failed.
///
/// The connection that owned the row is gone, so nothing else would ever clear
/// the flag: the row is kept here and retried from the RTMP poll loop.
enum PendingDeactivation {
    Publisher(Publisher),
    Player(Player),
}

/// Outcome of a deactivation retry.
enum DeactivationOutcome {
    /// The row was written with `active=0`.
    Done,
    /// The row no longer exists — the deactivation is complete.
    Gone,
    /// The write failed — the row must be retried later.
    Failed,
}

impl PendingDeactivation {
    /// Write the row back with `active=0`.
    ///
    /// `Db::publisher_update`/`Db::player_update` report "no row updated" and
    /// a failed write the same way, so a vanished row is told apart from a
    /// database error by a read-only existence check: a row that is gone
    /// needs no retry, while an existing row (or an unreadable database)
    /// must be retried — dropping it would leave `active=1` and block every
    /// later publish to that stream.
    fn deactivate(&self, db: &Db) -> DeactivationOutcome {
        let updated = match self {
            PendingDeactivation::Publisher(p) => db.publisher_update(&p.id, p),
            PendingDeactivation::Player(p) => db.player_update(&p.id, p),
        };
        if updated {
            return DeactivationOutcome::Done;
        }
        let exists = match self {
            PendingDeactivation::Publisher(p) => db.publisher_exists(&p.id),
            PendingDeactivation::Player(p) => db.player_exists(&p.id),
        };
        if exists {
            DeactivationOutcome::Failed
        } else {
            DeactivationOutcome::Gone
        }
    }

    /// Role name, stream id and session id — for logs.
    fn describe(&self) -> (&'static str, &str, &str) {
        match self {
            PendingDeactivation::Publisher(p) => ("publisher", &p.stream_id, &p.id),
            PendingDeactivation::Player(p) => ("player", &p.stream_id, &p.id),
        }
    }
}

/// A connection that lost its stream to a newer publisher.
struct DisplacedPublisher {
    stream_id: String,
    state: DisplacedState,
}

#[derive(PartialEq, Eq)]
enum DisplacedState {
    /// Its session is still being ended, which can fail: leave it alone.
    Ending,
    /// Its session has ended: the poll loop closes the connection.
    Ended,
    /// The connection is gone; this many other shards still have to release
    /// the route they hold for its relayed media.
    Gone(usize),
}

/// DB-backed [`RtmpEventHandler`]. Each connection's role(s) and DB row(s)
/// live in a per-connection map entry, captured at publish/play time — so
/// closing one connection can never touch another connection's row, unlike
/// state keyed only by stream id.
pub struct DbRtmpBridge {
    db: Arc<Db>,
    conns: Mutex<HashMap<ConnId, ConnState>>,
    /// Bumped whenever any connection arms `player_stats_reset_pending`, so the
    /// poll loop can throttle `update_player_stats` to its once-per-second
    /// debounce without ever delaying a rebase (see `player_stats_generation`).
    player_stats_generation: std::sync::atomic::AtomicU64,
    /// Publisher counterpart, for `publisher_stats_reset_pending` and
    /// `update_publisher_stats`.
    publisher_stats_generation: std::sync::atomic::AtomicU64,
    /// Fast-path play rows whose `PersistPlay` job is still queued. Their
    /// in-memory slot is settled by the queued write, not by a release that
    /// sees no durable row yet.
    pending_fast_play_rows: Mutex<HashSet<String>>,
    deleted_streams: Arc<Mutex<HashSet<String>>>,
    /// Failed publish/play auth attempts keyed by client IP (not `ConnId`) so
    /// reconnecting on a fresh TCP connection does not reset the window —
    /// see `is_auth_rate_limited`.
    auth_failures: Mutex<HashMap<String, Vec<Instant>>>,
    /// Durable coordinator (standalone or cluster). Set after construction.
    coordinator: Mutex<Option<Arc<StateCoordinator>>>,
    /// Per-connection acquired ownership epoch (cluster fencing).
    ownership_epochs: Mutex<HashMap<ConnId, (String, u64)>>,
    /// Ownership releases that failed on connection close. Retried from the
    /// RTMP poll loop — once `on_close` finishes there is no later conn
    /// lifecycle event that would retry otherwise.
    #[cfg(feature = "cluster")]
    pending_ownership_releases: Mutex<Vec<(String, u64)>>,
    /// Connections whose roles were force-abandoned (delete-drain timeout).
    /// The RTMP poll loop closes these sockets after `deleted_streams` no
    /// longer matches (finalize already cleared the marker).
    pending_force_close: Mutex<HashSet<ConnId>>,
    /// Publisher/player rows whose `active=1` deactivation write failed on
    /// connection close. Retried from the RTMP poll loop — once `on_close`
    /// finishes there is no later conn lifecycle event that would retry.
    pending_deactivations: Mutex<Vec<PendingDeactivation>>,
    /// Connections whose publisher role a newer publish with the same key
    /// took over, with the stream. The poll loop closes them and removes the
    /// entry once the library has dropped the connection; the new publisher
    /// starts only then, because the old one still holds the media route.
    displaced_publishers: Mutex<HashMap<ConnId, DisplacedPublisher>>,
    /// Rows deactivated by takeovers in the auth worker's current batch, so
    /// a failed commit can deactivate them again.
    displaced_rows: Mutex<Vec<Publisher>>,
    /// When the last deactivation retry ran, so a persistently failing DB is
    /// not written to on every poll tick.
    last_deactivation_retry: Mutex<Option<Instant>>,
    /// Test hook: number of remote-play unsubscribe calls issued (asserts one
    /// per abandoned local play role).
    #[cfg(all(test, feature = "cluster"))]
    remote_play_unsubscribes: std::sync::atomic::AtomicUsize,
    /// Test hook: runs after the deactivation write in
    /// [`DbRtmpBridge::release_player_if_id`] and before its still-current
    /// check, so a test can interleave a replacement player session.
    #[cfg(all(test, feature = "cluster"))]
    player_release_after_update_hook: Mutex<Option<PlayerReleaseHook>>,
}

/// Strip the port from a `host:port` / `[host]:port` remote address string,
/// leaving a stable per-client identity to key auth-failure tracking by.
fn remote_ip_of(remote_addr: &str) -> String {
    if let Ok(sock) = remote_addr.parse::<std::net::SocketAddr>() {
        return match sock.ip() {
            std::net::IpAddr::V4(v4) => v4.to_string(),
            std::net::IpAddr::V6(v6) => v6
                .to_ipv4_mapped()
                .map(|mapped| mapped.to_string())
                .unwrap_or_else(|| v6.to_string()),
        };
    }
    if let Some(rest) = remote_addr.strip_prefix('[')
        && let Some(end) = rest.find(']')
    {
        return rest[..end].to_string();
    }
    match remote_addr.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => host.to_string(),
        _ => remote_addr.to_string(),
    }
}

fn peer_label(cs: &ConnState) -> &str {
    if !cs.remote_addr.is_empty() {
        cs.remote_addr.as_str()
    } else if !cs.remote_ip.is_empty() {
        cs.remote_ip.as_str()
    } else {
        "unknown"
    }
}

fn apply_publisher_codecs(pub_row: &mut Publisher, video_codec: &str, audio_codec: &str) {
    if !video_codec.is_empty() {
        pub_row.video_codec = video_codec.to_string();
    }
    if !audio_codec.is_empty() {
        pub_row.audio_codec = audio_codec.to_string();
    }
}

fn apply_publisher_metadata(pub_row: &mut Publisher, metadata: PublisherStreamMetadata) {
    if let Some(w) = metadata.video_width.filter(|v| *v > 0) {
        pub_row.video_width = w;
    }
    if let Some(h) = metadata.video_height.filter(|v| *v > 0) {
        pub_row.video_height = h;
    }
    if let Some(fps) = metadata.framerate.filter(|v| *v > 0.0 && v.is_finite()) {
        pub_row.fps = fps;
    }
    if let Some(sr) = metadata.audio_sample_rate.filter(|v| *v > 0) {
        pub_row.audio_sample_rate = sr;
    }
    if let Some(ch) = metadata.audio_channels.filter(|v| *v > 0) {
        pub_row.audio_channels = ch;
    }
}

impl DbRtmpBridge {
    /// Create a new bridge backed by the given database handle.
    pub fn new(db: Arc<Db>, deleted_streams: Arc<Mutex<HashSet<String>>>) -> Self {
        DbRtmpBridge {
            db,
            conns: Mutex::new(HashMap::new()),
            player_stats_generation: std::sync::atomic::AtomicU64::new(0),
            publisher_stats_generation: std::sync::atomic::AtomicU64::new(0),
            pending_fast_play_rows: Mutex::new(HashSet::new()),
            deleted_streams,
            auth_failures: Mutex::new(HashMap::new()),
            coordinator: Mutex::new(None),
            ownership_epochs: Mutex::new(HashMap::new()),
            #[cfg(feature = "cluster")]
            pending_ownership_releases: Mutex::new(Vec::new()),
            pending_force_close: Mutex::new(HashSet::new()),
            pending_deactivations: Mutex::new(Vec::new()),
            displaced_publishers: Mutex::new(HashMap::new()),
            displaced_rows: Mutex::new(Vec::new()),
            last_deactivation_retry: Mutex::new(None),
            #[cfg(all(test, feature = "cluster"))]
            remote_play_unsubscribes: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(all(test, feature = "cluster"))]
            player_release_after_update_hook: Mutex::new(None),
        }
    }

    pub(crate) fn db(&self) -> &Arc<Db> {
        &self.db
    }

    pub fn set_coordinator(&self, coordinator: Arc<StateCoordinator>) {
        *self.coordinator.lock() = Some(coordinator);
    }

    #[cfg(feature = "cluster")]
    pub fn cluster_manager(&self) -> Option<Arc<crate::cluster::ClusterManager>> {
        self.coordinator
            .lock()
            .as_ref()
            .and_then(|c| c.cluster_manager().cloned())
    }

    pub fn ownership_epoch_for_stream(&self, stream_id: &str) -> Option<u64> {
        self.ownership_epochs
            .lock()
            .values()
            .find(|(sid, _)| sid == stream_id)
            .map(|(_, ep)| *ep)
    }

    /// Re-stamp every local publisher connection for `stream_id` with the
    /// epoch just reacquired after an isolation/partition recovery, so
    /// exported frames are fenced under the epoch the cluster stores.
    /// Returns whether any live publisher connection was re-stamped.
    pub fn retag_stream_epoch(&self, stream_id: &str, epoch: u64) -> bool {
        let mut epochs = self.ownership_epochs.lock();
        let mut retagged = false;
        for (sid, ep) in epochs.values_mut() {
            if sid == stream_id {
                *ep = epoch;
                retagged = true;
            }
        }
        retagged
    }

    /// Per-connection ownership epoch claimed for this publisher socket.
    /// Used when stamping exported relay frames — never fall back to a
    /// durable/current stream epoch (that can label frames with a peer's
    /// fencing token after a local release).
    pub fn ownership_epoch_for_conn(&self, conn: ConnId) -> Option<u64> {
        self.ownership_epochs.lock().get(&conn).map(|(_, ep)| *ep)
    }

    /// Map RTMP relay route key (URL stream name / publish key) to DB stream id.
    pub fn stream_id_for_publish_route(&self, stream_key: &str) -> Option<String> {
        match self.db.stream_find_by_publish_key_any(stream_key) {
            DbLookup::Ok(s) => Some(s.id),
            _ => None,
        }
    }

    /// Resolve the durable stream id for a media-output / recording frame.
    ///
    /// Prefers treating `frame_route` as a stream **id** (librtmp2-server pins
    /// `relay_key` to the DB id) so a late bridge republish cannot reattribute
    /// already-exported frames, and so `id == other.publish_key` cannot steal
    /// sinks via publish_key lookup. Falls back to the conn mapping, then
    /// publish_key resolution.
    pub fn resolve_media_output_stream_id(&self, conn: ConnId, frame_route: &str) -> String {
        // Fast path for the normal pinned configuration: `relay_key` already
        // carries the durable stream id, so the per-frame DB lookup would only
        // confirm what the connection map already holds.
        let sid = self.stream_id_for_conn(conn);
        if !sid.is_empty() && sid == frame_route {
            return sid;
        }
        if let DbLookup::Ok(s) = self.db.stream_get(frame_route) {
            return s.id;
        }
        if !sid.is_empty() {
            return sid;
        }
        self.stream_id_for_publish_route(frame_route)
            .unwrap_or_else(|| frame_route.to_string())
    }

    /// True once `on_connect` has recorded a remote IP for `conn`. Lets
    /// callers that may need to register a connection mid-poll (before the
    /// normal `on_connect` pass runs) skip the redundant re-registration and
    /// its log line on every subsequent publish/play attempt.
    pub(crate) fn is_registered(&self, conn: ConnId) -> bool {
        self.conns
            .lock()
            .get(&conn)
            .is_some_and(|cs| !cs.remote_ip.is_empty())
    }

    /// The publisher/player rows `conn` currently holds (copies).
    pub(crate) fn session_rows(&self, conn: ConnId) -> (Option<Publisher>, Option<Player>) {
        self.conns
            .lock()
            .get(&conn)
            .map_or((None, None), |cs| (cs.publisher.clone(), cs.player.clone()))
    }

    /// Aggregated source identity for an auth-failure bucket. IPv4 sources are
    /// used as-is; an IPv6 source is masked to its /64 so a host that holds a
    /// routed prefix cannot mint one bucket per address it controls.
    fn auth_failure_source(remote_ip: &str) -> String {
        match remote_ip.parse::<std::net::IpAddr>() {
            Ok(std::net::IpAddr::V6(v6)) => match v6.to_ipv4_mapped() {
                Some(v4) => v4.to_string(),
                None => {
                    let mut octets = v6.octets();
                    octets[8..].fill(0);
                    format!("[{}]", std::net::Ipv6Addr::from(octets))
                }
            },
            _ => remote_ip.to_string(),
        }
    }

    /// Auth-failure bucket key. The role is part of the key so a successful
    /// publish cannot clear a play-failure window (and vice versa) from the
    /// same IP, which would otherwise let one legitimate role defeat
    /// `RTMP_AUTH_MAX_FAILURES` for the other.
    fn auth_rate_key(conn: ConnId, remote_ip: &str, role: &str) -> String {
        if remote_ip.is_empty() {
            // Per-connection bucket when on_connect has not run yet (unit tests
            // calling the bridge directly) — avoids a shared "" bucket while
            // still bounding brute-force attempts per TCP session.
            format!("conn:{conn}:{role}")
        } else {
            format!("{}:{role}", Self::auth_failure_source(remote_ip))
        }
    }

    /// True when `rate_key` (see [`Self::auth_rate_key`]) has exhausted its
    /// failure budget. A source without a bucket is never pre-emptively
    /// rejected: it still gets its credential verification, and only a failed
    /// attempt spends budget. A saturated map therefore cannot turn this
    /// per-source limiter into a node-wide fail-closed gate.
    fn is_auth_rate_limited(&self, rate_key: &str) -> bool {
        let mut guard = self.auth_failures.lock();
        let now = Instant::now();
        let Some(entries) = guard.get_mut(rate_key) else {
            return false;
        };
        entries.retain(|t| {
            now.checked_duration_since(*t)
                .is_none_or(|age| age < RTMP_AUTH_FAILURE_WINDOW)
        });
        if entries.is_empty() {
            guard.remove(rate_key);
            return false;
        }
        Self::active_auth_failure_count(entries, now) >= RTMP_AUTH_MAX_FAILURES
    }

    /// Drop every tracked IP whose failure window has fully expired, so
    /// one-off failures from many distinct IPs don't accumulate forever.
    fn purge_expired_auth_failures(guard: &mut HashMap<String, Vec<Instant>>, now: Instant) {
        guard.retain(|_, entries| {
            entries.retain(|t| {
                now.checked_duration_since(*t)
                    .is_none_or(|age| age < RTMP_AUTH_FAILURE_WINDOW)
            });
            !entries.is_empty()
        });
    }

    fn active_auth_failure_count(entries: &[Instant], now: Instant) -> usize {
        entries
            .iter()
            .copied()
            .filter(|t| {
                now.checked_duration_since(*t)
                    .is_none_or(|age| age < RTMP_AUTH_FAILURE_WINDOW)
            })
            .count()
    }

    /// Remove the least-recently-active IP bucket when still at capacity
    /// after purging expired entries. Actively rate-limited buckets are never
    /// evicted — dropping one would reset its failure window and let a client
    /// immediately resume brute-forcing publish/play keys.
    fn evict_oldest_eligible_auth_failure_bucket(
        guard: &mut HashMap<String, Vec<Instant>>,
        now: Instant,
    ) -> bool {
        let Some(oldest_key) = guard
            .iter()
            .filter(|(_, entries)| {
                Self::active_auth_failure_count(entries, now) < RTMP_AUTH_MAX_FAILURES
            })
            .min_by_key(|(_, entries)| entries.last().copied().unwrap_or_else(Instant::now))
            .map(|(key, _)| key.clone())
        else {
            return false;
        };
        guard.remove(&oldest_key);
        true
    }

    fn record_auth_failure(&self, remote_ip: &str) {
        let mut guard = self.auth_failures.lock();
        let now = Instant::now();
        if !guard.contains_key(remote_ip) && guard.len() >= MAX_TRACKED_AUTH_FAILURE_KEYS {
            Self::purge_expired_auth_failures(&mut guard, now);
            if guard.len() >= MAX_TRACKED_AUTH_FAILURE_KEYS
                && !Self::evict_oldest_eligible_auth_failure_bucket(&mut guard, now)
            {
                // Every tracked source is actively rate-limited; keep their
                // buckets and leave this new source untracked. It is still
                // subject to credential verification (the limiter never denies
                // a source without a bucket), so a saturated map cannot become
                // a global gate, and the map stays bounded.
                return;
            }
        }
        let entries = guard.entry(remote_ip.to_string()).or_default();
        entries.retain(|t| {
            now.checked_duration_since(*t)
                .is_none_or(|age| age < RTMP_AUTH_FAILURE_WINDOW)
        });
        entries.push(now);
    }

    fn clear_auth_failures(&self, remote_ip: &str) {
        self.auth_failures.lock().remove(remote_ip);
    }

    /// All DB stream ids this connection currently holds (publisher and/or player).
    /// When both roles are active on different streams, `ConnState.stream_id`
    /// follows the publisher — callers must not use it alone for per-stream
    /// drain/eviction.
    pub fn stream_ids_for_conn(&self, conn: ConnId) -> Vec<String> {
        let guard = self.conns.lock();
        let Some(cs) = guard.get(&conn) else {
            return Vec::new();
        };
        let mut ids = Vec::with_capacity(2);
        if let Some(p) = cs.publisher.as_ref() {
            ids.push(p.stream_id.clone());
        }
        if let Some(pl) = cs.player.as_ref()
            && !ids.iter().any(|id| id == &pl.stream_id)
        {
            ids.push(pl.stream_id.clone());
        }
        if ids.is_empty() && !cs.stream_id.is_empty() {
            ids.push(cs.stream_id.clone());
        }
        ids
    }

    /// DB stream id for the active publisher role on this connection, if any.
    pub fn publisher_stream_id_for_conn(&self, conn: ConnId) -> Option<String> {
        self.conns
            .lock()
            .get(&conn)
            .and_then(|cs| cs.publisher.as_ref().map(|p| p.stream_id.clone()))
    }

    /// DB stream id for the active player role on this connection, if any.
    pub fn player_stream_id_for_conn(&self, conn: ConnId) -> Option<String> {
        self.conns
            .lock()
            .get(&conn)
            .and_then(|cs| cs.player.as_ref().map(|pl| pl.stream_id.clone()))
    }

    /// Active RTMP connections with a publisher or player row on `stream_id`.
    pub fn live_conn_count_for_stream(&self, stream_id: &str) -> usize {
        self.conns
            .lock()
            .values()
            .filter(|cs| {
                cs.publisher
                    .as_ref()
                    .is_some_and(|p| p.stream_id == stream_id)
                    || cs
                        .player
                        .as_ref()
                        .is_some_and(|pl| pl.stream_id == stream_id)
            })
            .count()
    }

    /// Durable active publisher/player rows for one stream.
    ///
    /// A publish/play authorization writes its row before the RTMP shard
    /// installs the in-memory role. The stream-delete drain must count both
    /// sources: otherwise a delete that starts in that window sees zero live
    /// connections, finalizes the stream, and the authorization then installs
    /// a ghost role on a row that no longer exists. On a database error this
    /// returns 1 (fail closed) so the caller waits instead of deleting.
    pub fn durable_session_count_for_stream(&self, stream_id: &str) -> usize {
        match self.db.active_session_count_for_stream(stream_id) {
            Ok(count) => count,
            Err(e) => {
                crate::log_error!(
                    "RTMP: failed to count durable sessions for stream '{stream_id}': {e}"
                );
                1
            }
        }
    }

    fn restore_publisher_row(&self, old_pub: &Publisher) -> bool {
        let mut restored = old_pub.clone();
        restored.active = true;
        let old_id = restored.id.clone();
        if self.db.publisher_update(&old_id, &restored) {
            return true;
        }
        self.db.publisher_try_acquire(&restored)
    }

    fn restore_player_row(&self, old_player: &Player) -> bool {
        let mut restored = old_player.clone();
        restored.active = true;
        let prior_id = restored.id.clone();
        if self.db.player_update(&prior_id, &restored) {
            return true;
        }
        self.db.player_try_acquire(&restored)
    }

    /// Return the DB stream id for a publishing connection, or empty string.
    pub fn stream_id_for_conn(&self, conn: ConnId) -> String {
        self.conns
            .lock()
            .get(&conn)
            .map(|s| s.stream_id.clone())
            .unwrap_or_default()
    }

    /// Configured viewer slot id for an active player connection.
    pub fn viewer_id_for_conn(&self, conn: ConnId) -> String {
        self.conns
            .lock()
            .get(&conn)
            .map(|s| s.viewer_id.clone())
            .unwrap_or_default()
    }

    /// Whether this connection already owns an authorized player slot.
    pub fn has_player(&self, conn: ConnId) -> bool {
        self.conns
            .lock()
            .get(&conn)
            .map(|s| s.player.is_some())
            .unwrap_or(false)
    }

    /// Whether this connection already owns an authorized publisher slot.
    pub fn has_publisher(&self, conn: ConnId) -> bool {
        self.conns
            .lock()
            .get(&conn)
            .map(|s| s.publisher.is_some())
            .unwrap_or(false)
    }

    /// Queue `conn` for the normal close path instead of tearing its bridge
    /// state down inline.
    ///
    /// Used when a rolled-back authorization group leaves the in-memory state
    /// ahead of the transaction: the poll loop notices the flag, closes the
    /// socket and then runs [`on_close`](Self::on_close), which deactivates
    /// whatever rows the connection still holds and releases ownership.
    pub(crate) fn force_close(&self, conn: ConnId) {
        self.pending_force_close.lock().insert(conn);
    }

    /// `has_publisher(conn) || has_player(conn)` in one lock instead of two —
    /// used on the per-tick poll path, where every tracked connection is
    /// checked once per poll.
    pub fn has_authorized_session(&self, conn: ConnId) -> bool {
        self.conns
            .lock()
            .get(&conn)
            .map(|s| s.publisher.is_some() || s.player.is_some())
            .unwrap_or(false)
    }

    /// Peer address (`IP:port`) recorded at `on_connect`, falling back to
    /// the bare IP or the literal `"unknown"`; empty only if the connection
    /// isn't tracked at all.
    pub fn remote_addr_for_conn(&self, conn: ConnId) -> String {
        self.conns
            .lock()
            .get(&conn)
            .map(|cs| peer_label(cs).to_string())
            .unwrap_or_default()
    }

    fn peer_for(&self, conn: ConnId) -> String {
        let addr = self.remote_addr_for_conn(conn);
        if addr.is_empty() {
            "unknown".to_string()
        } else {
            addr
        }
    }

    /// Like `peer_for` plus the bare `remote_ip` (for auth rate-limit
    /// keying), read under a single `conns` lock instead of two.
    fn remote_ip_and_peer(&self, conn: ConnId) -> (String, String) {
        let guard = self.conns.lock();
        let Some(cs) = guard.get(&conn) else {
            return (String::new(), "unknown".to_string());
        };
        let remote_ip = cs.remote_ip.clone();
        let peer = peer_label(cs).to_string();
        (remote_ip, peer)
    }

    /// Force all active local publishers on `stream_id` off (cluster heal).
    pub fn force_unpublish_stream(&self, stream_id: &str) {
        let conns: Vec<ConnId> = self
            .conns
            .lock()
            .iter()
            .filter_map(|(id, cs)| {
                cs.publisher
                    .as_ref()
                    .filter(|p| p.stream_id == stream_id && p.active)
                    .map(|_| *id)
            })
            .collect();
        for conn in conns {
            self.release_publisher(conn);
        }
    }

    /// Abandon publisher/player ConnState roles for `stream_id` even when DB
    /// deactivation fails. Used when delete-drain times out so finalize is not
    /// blocked forever by a stuck `active=1` / ConnState mismatch.
    ///
    /// Also releases cluster ownership / remote play subscriptions for the
    /// abandoned roles and queues socket force-close for connections left with
    /// no authorized role (poll loop closes them after finalize clears
    /// `deleted_streams`).
    pub fn abandon_roles_for_stream(&self, stream_id: &str) {
        let mut abandoned_pubs: Vec<ConnId> = Vec::new();
        let mut abandoned_plays: Vec<String> = Vec::new();
        let mut force_close: Vec<ConnId> = Vec::new();
        {
            let mut guard = self.conns.lock();
            for (conn_id, cs) in guard.iter_mut() {
                let drop_pub = cs
                    .publisher
                    .as_ref()
                    .is_some_and(|p| p.stream_id == stream_id);
                let drop_play = cs
                    .player
                    .as_ref()
                    .is_some_and(|pl| pl.stream_id == stream_id);
                if drop_pub {
                    cs.publisher = None;
                    cs.publisher_last_stats_at = None;
                    cs.publisher_bytes_base = 0;
                    cs.publisher_bytes_at_last_stats = 0;
                    cs.publisher_stats_reset_pending = true;
                    self.publisher_stats_generation
                        .fetch_add(1, std::sync::atomic::Ordering::Release);
                    abandoned_pubs.push(*conn_id);
                }
                if drop_play {
                    if let Some(pl) = cs.player.take() {
                        abandoned_plays.push(pl.id);
                    }
                    cs.viewer_id.clear();
                    cs.player_last_stats_at = None;
                    cs.player_bytes_base = 0;
                    cs.player_bytes_at_last_stats = 0;
                    cs.player_stats_reset_pending = true;
                    self.player_stats_generation
                        .fetch_add(1, std::sync::atomic::Ordering::Release);
                }
                if drop_pub || drop_play {
                    if let Some(ref pub_row) = cs.publisher {
                        cs.stream_id = pub_row.stream_id.clone();
                    } else if let Some(ref pl) = cs.player {
                        cs.stream_id = pl.stream_id.clone();
                    } else {
                        cs.stream_id.clear();
                        force_close.push(*conn_id);
                    }
                }
            }
        }

        for conn_id in abandoned_pubs {
            self.try_release_ownership_for_conn_if_stream(conn_id, stream_id);
        }
        #[cfg(feature = "cluster")]
        for session in &abandoned_plays {
            self.maybe_unsubscribe_remote_play(session, stream_id);
        }
        #[cfg(not(feature = "cluster"))]
        let _ = abandoned_plays;

        if !force_close.is_empty() {
            let mut pending = self.pending_force_close.lock();
            for conn_id in force_close {
                pending.insert(conn_id);
            }
        }
    }

    /// True when delete-drain timeout queued a forced TCP close for `conn`.
    pub fn take_pending_force_close(&self, conn: ConnId) -> bool {
        self.pending_force_close.lock().remove(&conn)
    }

    /// Deactivate the publisher row for this connection without dropping the
    /// whole ConnState (player role / auth rate-limit bookkeeping may remain).
    ///
    /// The row is only removed from `ConnState` after the DB deactivation
    /// succeeds. If it fails, the role is left in place so `on_close` (or a
    /// later replace via `authorize_publish`) retries the deactivation
    /// instead of leaking an `active=1` row.
    pub fn release_publisher(&self, conn: ConnId) {
        let (pub_row, peer) = {
            let guard = self.conns.lock();
            match guard.get(&conn) {
                Some(cs) => (cs.publisher.clone(), peer_label(cs).to_string()),
                None => return,
            }
        };
        let Some(mut pub_row) = pub_row else {
            return;
        };
        pub_row.active = false;
        if !self.db.publisher_update(&pub_row.id, &pub_row) {
            if self.db.publisher_exists(&pub_row.id) {
                crate::log_error!("publisher release failed session={}", pub_row.id);
                return;
            }
            // The row was dropped out from under the session; clear the role.
            crate::log_warn!("publisher row {} vanished; clearing role", pub_row.id);
        }
        crate::log_info!(
            "RTMP: publisher released: stream={} session={} from {peer}",
            pub_row.stream_id,
            pub_row.id
        );

        // Release ownership only for the stream this publisher row owns. The
        // connection may already have acquired ownership of a new stream (a
        // same-connection stream switch installs its ownership entry before it
        // swaps `ConnState.publisher`), and releasing that entry here would
        // strip fencing from a live publisher.
        self.try_release_ownership_for_conn_if_stream(conn, &pub_row.stream_id);

        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return;
        };
        // Only clear if the role hasn't already moved on (e.g. replaced
        // while the DB call above was in flight).
        if cs.publisher.as_ref().map(|p| p.id.as_str()) != Some(pub_row.id.as_str()) {
            return;
        }
        cs.publisher = None;
        if let Some(ref player) = cs.player {
            cs.stream_id = player.stream_id.clone();
        } else {
            cs.stream_id.clear();
        }
        cs.publisher_last_stats_at = None;
        cs.publisher_bytes_base = 0;
        cs.publisher_bytes_at_last_stats = 0;
        // Arm a rebase for the next publish session on this connection:
        // authorize_publish only sets this when *replacing* an active
        // publisher, so a fresh publish after this release would
        // otherwise inherit a bytes_base of 0 and misattribute the
        // prior session's bytes to the new one.
        cs.publisher_stats_reset_pending = true;
        self.publisher_stats_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Deactivate the publisher session `publisher_id` when it is still this
    /// connection's publisher. A newer publish on the same connection has
    /// another id and is left in place. Used when the protocol layer rejects
    /// the completion that this session was created for.
    pub fn release_publisher_if_id(&self, conn: ConnId, publisher_id: &str) {
        let Some(mut row) = ({
            let guard = self.conns.lock();
            guard.get(&conn).and_then(|cs| {
                cs.publisher
                    .clone()
                    .filter(|publisher| publisher.id == publisher_id)
            })
        }) else {
            return;
        };
        row.active = false;
        if !self.db.publisher_update(&row.id, &row) {
            if self.db.publisher_exists(&row.id) {
                crate::log_error!("superseded publisher deactivation failed id={}", row.id);
                return;
            }
            crate::log_warn!("superseded publisher row {} vanished", row.id);
        }
        let still_current = self
            .conns
            .lock()
            .get(&conn)
            .and_then(|cs| cs.publisher.as_ref().map(|publisher| publisher.id.clone()));
        if still_current.as_deref() != Some(publisher_id) {
            return;
        }
        let owns_this_stream = self
            .ownership_epochs
            .lock()
            .get(&conn)
            .is_some_and(|(stream_id, _)| stream_id == &row.stream_id);
        if owns_this_stream {
            self.try_release_ownership_for_conn_if_stream(conn, &row.stream_id);
        }
        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return;
        };
        if cs
            .publisher
            .as_ref()
            .is_none_or(|publisher| publisher.id != publisher_id)
        {
            return;
        }
        cs.publisher = None;
        if let Some(ref player) = cs.player {
            cs.stream_id = player.stream_id.clone();
        } else {
            cs.stream_id.clear();
        }
        cs.publisher_last_stats_at = None;
        cs.publisher_bytes_base = 0;
        cs.publisher_bytes_at_last_stats = 0;
        cs.publisher_stats_reset_pending = true;
        self.publisher_stats_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Deactivate the player session `player_id` when it is still this
    /// connection's player. See [`Self::release_publisher_if_id`].
    pub fn release_player_if_id(&self, conn: ConnId, player_id: &str) {
        let Some(mut row) = ({
            let guard = self.conns.lock();
            guard
                .get(&conn)
                .and_then(|cs| cs.player.clone().filter(|player| player.id == player_id))
        }) else {
            return;
        };
        row.active = false;
        let updated = self.db.player_update(&row.id, &row);
        if !updated {
            if self.db.player_exists(&row.id) {
                crate::log_error!("superseded player deactivation failed session={}", row.id);
                return;
            }
            crate::log_warn!("superseded player row {} vanished; clearing role", row.id);
            if !self.pending_fast_play_rows.lock().contains(&row.id) {
                self.db.resync_player_counts();
            }
        }
        #[cfg(all(test, feature = "cluster"))]
        {
            // Deterministic interleave point for the regression test: runs
            // before the still-current check, like a replacement session
            // installed while the write above was in flight.
            let hook = self.player_release_after_update_hook.lock().take();
            if let Some(hook) = hook {
                hook(self, conn);
            }
        }
        let still_current = self
            .conns
            .lock()
            .get(&conn)
            .and_then(|cs| cs.player.as_ref().map(|player| player.id.clone()));
        if still_current.as_deref() != Some(player_id) {
            return;
        }
        #[cfg(feature = "cluster")]
        {
            let stream_id_for_unsub = row.stream_id.clone();
            self.maybe_unsubscribe_remote_play(&row.id, &stream_id_for_unsub);
        }
        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return;
        };
        if cs
            .player
            .as_ref()
            .is_none_or(|player| player.id != player_id)
        {
            return;
        }
        cs.player = None;
        cs.viewer_id.clear();
        if let Some(ref publisher) = cs.publisher {
            cs.stream_id = publisher.stream_id.clone();
        } else {
            cs.stream_id.clear();
        }
        cs.player_last_stats_at = None;
        cs.player_bytes_base = 0;
        cs.player_bytes_at_last_stats = 0;
        cs.player_stats_reset_pending = true;
        self.player_stats_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        drop(guard);
        if !updated {
            self.deactivate_player_if_present(&row);
        }
    }

    /// Deactivate the player row for this connection without dropping
    /// ConnState. See `release_publisher` for why removal from `ConnState`
    /// is deferred until the DB deactivation succeeds.
    pub fn release_player(&self, conn: ConnId) {
        let (player_row, peer) = {
            let guard = self.conns.lock();
            match guard.get(&conn) {
                Some(cs) => (cs.player.clone(), peer_label(cs).to_string()),
                None => return,
            }
        };
        let Some(mut player_row) = player_row else {
            return;
        };
        player_row.active = false;
        let updated = self.db.player_update(&player_row.id, &player_row);
        if !updated {
            if self.db.player_exists(&player_row.id) {
                crate::log_error!("player release failed session={}", player_row.id);
                return;
            }
            crate::log_warn!("player row {} vanished; clearing role", player_row.id);
            // Settle a queued fast-path row in its persist; otherwise rebuild.
            if !self.pending_fast_play_rows.lock().contains(&player_row.id) {
                self.db.resync_player_counts();
            }
        }
        crate::log_info!(
            "RTMP: player released: stream={} session={} from {peer}",
            player_row.stream_id,
            player_row.id
        );

        #[cfg(feature = "cluster")]
        {
            let stream_id_for_unsub = player_row.stream_id.clone();
            self.maybe_unsubscribe_remote_play(&player_row.id, &stream_id_for_unsub);
        }

        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return;
        };
        if cs.player.as_ref().map(|p| p.id.as_str()) != Some(player_row.id.as_str()) {
            return;
        }
        cs.player = None;
        cs.viewer_id.clear();
        if let Some(ref pub_row) = cs.publisher {
            cs.stream_id = pub_row.stream_id.clone();
        } else {
            cs.stream_id.clear();
        }
        cs.player_last_stats_at = None;
        cs.player_bytes_base = 0;
        cs.player_bytes_at_last_stats = 0;
        // See release_publisher: arm the rebase for the next play
        // session on this connection.
        cs.player_stats_reset_pending = true;
        self.player_stats_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        drop(guard);
        if !updated {
            // A queued persist can insert the row after this release wrote.
            self.deactivate_player_if_present(&player_row);
        }
    }

    /// Deactivate `row` if a concurrent persist inserted it. Idempotent.
    fn deactivate_player_if_present(&self, row: &Player) {
        if !self.db.player_exists(&row.id) {
            return;
        }
        let mut inactive = row.clone();
        inactive.active = false;
        if !self.db.player_update(&row.id, &inactive) {
            crate::log_error!("failed to retire persisted player session={}", row.id);
            if self.db.player_exists(&row.id) {
                self.pending_deactivations
                    .lock()
                    .push(PendingDeactivation::Player(inactive));
            }
        }
    }

    /// Update publisher stats (media bytes_in, bitrate, codec) in the DB.
    /// Calls within a second of the last update change nothing unless a rebase
    /// is pending, see [`Self::publisher_stats_generation`].
    /// Returns whether it took a sample.
    pub fn update_publisher_stats(
        &self,
        conn: ConnId,
        media_bytes_received: u64,
        video_codec: &str,
        audio_codec: &str,
        metadata: PublisherStreamMetadata,
    ) -> bool {
        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return false;
        };
        let Some(ref mut pub_row) = cs.publisher else {
            return false;
        };

        let now = Instant::now();
        if cs.publisher_stats_reset_pending {
            cs.publisher_stats_reset_pending = false;
            cs.publisher_bytes_base = media_bytes_received;
            cs.publisher_bytes_at_last_stats = 0;
            cs.publisher_last_stats_at = Some(now);

            pub_row.bytes_in = 0;
            pub_row.bitrate_kbps = 0.0;
            apply_publisher_codecs(pub_row, video_codec, audio_codec);
            apply_publisher_metadata(pub_row, metadata);

            let pub_id = pub_row.id.clone();
            let pub_row_clone = pub_row.clone();
            drop(guard);
            // Stats-only write: must not touch `active` (TOCTOU vs release_publisher).
            self.db.queue_publisher_stats(&pub_id, &pub_row_clone);
            return true;
        }

        let elapsed_secs = cs
            .publisher_last_stats_at
            .map(|t| now.duration_since(t).as_secs_f64())
            .unwrap_or(0.0);
        let session_bytes = media_bytes_received.saturating_sub(cs.publisher_bytes_base);
        let bytes_delta = session_bytes.saturating_sub(cs.publisher_bytes_at_last_stats);

        // Only flush to DB if at least 1 second has passed (rate-limit writes).
        if elapsed_secs < 1.0 && cs.publisher_last_stats_at.is_some() {
            return false;
        }

        let bitrate_kbps = if elapsed_secs > 0.0 {
            (bytes_delta as f64 * 8.0) / (elapsed_secs * 1000.0)
        } else {
            0.0
        };

        pub_row.bytes_in = session_bytes;
        pub_row.bitrate_kbps = bitrate_kbps;
        apply_publisher_codecs(pub_row, video_codec, audio_codec);
        apply_publisher_metadata(pub_row, metadata);

        cs.publisher_last_stats_at = Some(now);
        cs.publisher_bytes_at_last_stats = session_bytes;

        // Clone the row to release the lock before the DB call.
        let pub_id = pub_row.id.clone();
        let pub_row_clone = pub_row.clone();
        drop(guard);

        // Stats-only write: must not touch `active` (TOCTOU vs release_publisher).
        self.db.queue_publisher_stats(&pub_id, &pub_row_clone);
        true
    }

    /// Publisher counterpart of [`Self::player_stats_generation`], for
    /// callers that throttle `update_publisher_stats`.
    pub fn publisher_stats_generation(&self) -> u64 {
        self.publisher_stats_generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Changes whenever some connection's player stats must be rebased on its
    /// next `update_player_stats` call. A caller that throttles that call
    /// must make it immediately once this value differs from the one it saw.
    pub fn player_stats_generation(&self) -> u64 {
        self.player_stats_generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Update player stats (media bytes_out, bitrate) in the DB.
    /// Returns whether it took a sample.
    pub fn update_player_stats(&self, conn: ConnId, media_bytes_sent: u64) -> bool {
        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return false;
        };
        let Some(ref mut player_row) = cs.player else {
            return false;
        };

        let now = Instant::now();
        if cs.player_stats_reset_pending {
            cs.player_stats_reset_pending = false;
            cs.player_bytes_base = media_bytes_sent;
            cs.player_bytes_at_last_stats = 0;
            cs.player_last_stats_at = Some(now);

            player_row.bytes_out = 0;
            player_row.bitrate_kbps = 0.0;

            let player_id = player_row.id.clone();
            let row = player_row.clone();
            drop(guard);
            // Stats-only write: must not touch `active` (TOCTOU vs release_player).
            self.db.queue_player_stats(&player_id, &row);
            return true;
        }

        let elapsed_secs = cs
            .player_last_stats_at
            .map(|t| now.duration_since(t).as_secs_f64())
            .unwrap_or(0.0);
        let session_bytes = media_bytes_sent.saturating_sub(cs.player_bytes_base);
        let bytes_delta = session_bytes.saturating_sub(cs.player_bytes_at_last_stats);

        if elapsed_secs < 1.0 && cs.player_last_stats_at.is_some() {
            return false;
        }

        let bitrate_kbps = if elapsed_secs > 0.0 {
            (bytes_delta as f64 * 8.0) / (elapsed_secs * 1000.0)
        } else {
            0.0
        };

        player_row.bytes_out = session_bytes;
        player_row.bitrate_kbps = bitrate_kbps;
        cs.player_last_stats_at = Some(now);
        cs.player_bytes_at_last_stats = session_bytes;

        let player_id = player_row.id.clone();
        let row = player_row.clone();
        drop(guard);

        // Stats-only write: must not touch `active` (TOCTOU vs release_player).
        self.db.queue_player_stats(&player_id, &row);
        true
    }

    /// Persist the latest measured client↔server RTT for this connection.
    pub fn update_rtt(&self, conn: ConnId, rtt_ms: f64) {
        if !rtt_ms.is_finite() || rtt_ms <= 0.0 {
            return;
        }

        let mut guard = self.conns.lock();
        let Some(cs) = guard.get_mut(&conn) else {
            return;
        };

        let now = Instant::now();
        let elapsed_secs = cs
            .last_rtt_at
            .map(|t| now.duration_since(t).as_secs_f64())
            .unwrap_or(f64::INFINITY);
        if elapsed_secs < 1.0 && cs.last_rtt_at.is_some() {
            return;
        }

        let mut pub_update = None;
        let mut player_update = None;

        if let Some(ref mut pub_row) = cs.publisher {
            pub_row.rtt_ms = rtt_ms;
            pub_update = Some((pub_row.id.clone(), pub_row.clone()));
        }

        if let Some(ref mut player_row) = cs.player {
            player_row.rtt_ms = rtt_ms;
            player_update = Some((player_row.id.clone(), player_row.clone()));
        }

        if pub_update.is_none() && player_update.is_none() {
            return;
        }

        cs.last_rtt_at = Some(now);
        drop(guard);

        // Stats-only write: must not touch `active` (TOCTOU vs release_*).
        if let Some((pub_id, row)) = pub_update {
            self.db.queue_publisher_stats(&pub_id, &row);
        }
        if let Some((player_id, row)) = player_update {
            self.db.queue_player_stats(&player_id, &row);
        }
    }

    /// Ends the publisher session another local connection holds on
    /// `stream_id`, so that `conn` can take the stream over. The caller has
    /// already verified the publish key. Returns whether a session ended.
    ///
    /// An encoder that lost its network reconnects long before the server
    /// notices that the old connection is dead.
    fn displace_publisher(&self, stream_id: &str, conn: ConnId, peer: &str) -> bool {
        let holder = {
            let guard = self.conns.lock();
            guard.iter().find_map(|(&id, cs)| {
                let row = cs.publisher.as_ref()?;
                (id != conn && row.stream_id == stream_id)
                    .then(|| (id, row.clone(), peer_label(cs).to_string()))
            })
        };
        let Some((old_conn, row, old_peer)) = holder else {
            return false;
        };
        // Before the role is cleared: a fast-path publish that finds the
        // stream free must also find this entry.
        self.displaced_publishers.lock().insert(
            old_conn,
            DisplacedPublisher {
                stream_id: stream_id.to_string(),
                state: DisplacedState::Ending,
            },
        );
        self.release_publisher(old_conn);
        if self
            .session_rows(old_conn)
            .0
            .is_some_and(|now| now.id == row.id)
        {
            // The deactivation failed, so the old session goes on.
            self.displaced_publishers.lock().remove(&old_conn);
            return false;
        }
        if let Some(entry) = self.displaced_publishers.lock().get_mut(&old_conn) {
            entry.state = DisplacedState::Ended;
        }
        self.displaced_rows.lock().push(row);
        crate::log_info!(
            "RTMP: publisher on stream '{stream_id}' from {old_peer} replaced by a new \
             connection from {peer}"
        );
        true
    }

    /// Connections to close because a newer publisher took their stream over.
    pub(crate) fn displaced_conns(&self) -> Vec<ConnId> {
        self.displaced_publishers
            .lock()
            .iter()
            .filter(|(_, displaced)| displaced.state == DisplacedState::Ended)
            .map(|(&conn, _)| conn)
            .collect()
    }

    /// The library has dropped `conn`. The publisher that took over its
    /// stream may start once `other_shards` shards have called
    /// [`Self::displaced_route_released`].
    pub(crate) fn displaced_conn_gone(&self, conn: ConnId, other_shards: usize) {
        let mut displaced = self.displaced_publishers.lock();
        if other_shards == 0 {
            displaced.remove(&conn);
        } else if let Some(entry) = displaced.get_mut(&conn) {
            entry.state = DisplacedState::Gone(other_shards);
        }
    }

    /// One more shard has released the route it held for media of `conn`.
    pub(crate) fn displaced_route_released(&self, conn: ConnId) {
        let mut displaced = self.displaced_publishers.lock();
        let Some(DisplacedState::Gone(left)) = displaced.get_mut(&conn).map(|d| &mut d.state)
        else {
            return;
        };
        *left -= 1;
        if *left == 0 {
            displaced.remove(&conn);
        }
    }

    /// Whether `conn` holds a publisher whose stream another connection is
    /// still being removed from.
    pub(crate) fn waits_for_displaced_publisher(&self, conn: ConnId) -> bool {
        let Some(row) = self.session_rows(conn).0 else {
            return false;
        };
        self.displaced_publishers
            .lock()
            .iter()
            .any(|(&id, displaced)| id != conn && displaced.stream_id == row.stream_id)
    }

    /// Deactivates a publisher row that no connection owns any more. A failed
    /// write is retried by [`Self::retry_pending_deactivations`].
    pub(crate) fn deactivate_orphaned_publisher(&self, mut row: Publisher) {
        row.active = false;
        let pending = PendingDeactivation::Publisher(row);
        if matches!(pending.deactivate(&self.db), DeactivationOutcome::Failed) {
            self.pending_deactivations.lock().push(pending);
        }
    }

    /// Takes the rows deactivated by takeovers since the last call.
    pub(crate) fn take_displaced_rows(&self) -> Vec<Publisher> {
        std::mem::take(&mut *self.displaced_rows.lock())
    }

    fn try_authorize_publish(
        &self,
        conn: ConnId,
        app: &str,
        stream_key: &str,
    ) -> Result<(), AuthFailureKind> {
        let peer = self.peer_for(conn);
        crate::log_info!("RTMP: publish request app='{app}' key=<redacted> from {peer}");

        // Look up ignoring `enabled` so a valid key for a disabled/pending-delete
        // stream is classified as an operational rejection below, not a
        // credential mismatch — otherwise a publisher retrying against its own
        // just-disabled stream would burn the shared per-IP auth-failure budget.
        let stream = match self.db.stream_find_by_publish_key_any(stream_key) {
            DbLookup::Ok(stream) => stream,
            DbLookup::Missing => {
                crate::log_warn!(
                    "RTMP: publish rejected — invalid publish_key for app='{app}' from {peer}"
                );
                return Err(AuthFailureKind::Credential);
            }
            DbLookup::Failed => {
                // A database fault is not a credential mismatch: mirror the
                // play path and classify it as operational so a transient
                // lookup error does not consume the per-IP publish auth budget.
                crate::log_warn!(
                    "RTMP: publish rejected — stream lookup failed for app='{app}' from {peer}"
                );
                return Err(AuthFailureKind::Operational);
            }
        };
        if !stream.enabled {
            crate::log_warn!(
                "RTMP: publish rejected — stream '{}' is disabled from {peer}",
                stream.id
            );
            return Err(AuthFailureKind::RecognizedKey);
        }
        if self.deleted_streams.lock().contains(&stream.id) {
            crate::log_warn!(
                "RTMP: publish rejected — stream '{}' is being deleted from {peer}",
                stream.id
            );
            return Err(AuthFailureKind::RecognizedKey);
        }
        if stream.app != app {
            crate::log_warn!(
                "RTMP: publish rejected — key belongs to app='{}', requested app='{app}' from {peer}",
                stream.app
            );
            return Err(AuthFailureKind::Credential);
        }

        let pub_id = match keygen::keygen_stream_key(PREFIX_PUBLISH_KEY) {
            Ok(id) => id,
            Err(e) => {
                crate::log_warn!(
                    "RTMP: publish rejected — session id generation failed from {peer}: {e}"
                );
                return Err(AuthFailureKind::Operational);
            }
        };

        let pub_row = Publisher {
            id: pub_id,
            stream_id: stream.id.clone(),
            app: app.to_string(),
            stream_name: stream.name.clone(),
            active: true,
            connected_at: crate::db::now_ts(),
            ..Default::default()
        };

        let old_pub = {
            let guard = self.conns.lock();
            guard.get(&conn).and_then(|cs| cs.publisher.clone())
        };
        let replacing_publisher = old_pub.is_some();
        // Prior Raft ownership for this connection (released only after a successful
        // switch to a different stream — see below).
        let prior_ownership = self.ownership_epochs.lock().get(&conn).cloned();
        if let Some(mut prior) = old_pub.clone() {
            prior.active = false;
            let prior_id = prior.id.clone();
            if !self.db.publisher_update(&prior_id, &prior) {
                crate::log_warn!(
                    "RTMP: publish rejected — failed to deactivate prior publisher row from {peer}"
                );
                return Err(AuthFailureKind::Operational);
            }
        }

        // Reserve the local publisher slot BEFORE advancing Raft ownership.
        // Acquiring ownership first then failing try_acquire would release the
        // new epoch and wipe fencing for an already-active publisher on this node.
        if !self.db.publisher_try_acquire(&pub_row)
            && !(self.displace_publisher(&stream.id, conn, &peer)
                && self.db.publisher_try_acquire(&pub_row))
        {
            if let Some(ref prior) = old_pub
                && !self.restore_publisher_row(prior)
            {
                crate::log_error!(
                    "RTMP: publish rollback failed — prior publisher row remains inactive from {peer}"
                );
            }
            crate::log_warn!(
                "RTMP: publish rejected — stream '{}' already has an active publisher from {peer}",
                stream.id
            );
            return Err(AuthFailureKind::StreamBusy);
        }

        let mut acquired_epoch: Option<u64> = None;
        if let Some(coord) = self.coordinator.lock().clone() {
            let (node_id, epoch) = {
                #[cfg(feature = "cluster")]
                {
                    if let Some(mgr) = coord.cluster_manager() {
                        (mgr.node_id(), mgr.ownership().next_epoch())
                    } else {
                        (0u64, 1u64)
                    }
                }
                #[cfg(not(feature = "cluster"))]
                {
                    (0u64, 1u64)
                }
            };
            match coord.acquire_stream_owner(&stream.id, node_id, epoch, crate::db::now_ts()) {
                Ok(ep) => {
                    acquired_epoch = Some(ep);
                }
                Err(e) => {
                    let mut failed = pub_row.clone();
                    failed.active = false;
                    let _ = self.db.publisher_update(&failed.id, &failed);
                    if let Some(ref prior) = old_pub
                        && !self.restore_publisher_row(prior)
                    {
                        crate::log_error!(
                            "RTMP: publish rollback failed — prior publisher row remains inactive from {peer}"
                        );
                    }
                    crate::log_warn!(
                        "RTMP: publish rejected — cluster ownership acquire failed for '{}' from {peer}: {e:?}",
                        stream.id
                    );
                    return Err(AuthFailureKind::StreamBusy);
                }
            }
        }

        if let Some(ep) = acquired_epoch {
            // Successful A→B switch: release prior ownership. On failure keep
            // the prior map entry (do not overwrite with B), drop the new
            // claim, and reject so close/retry can release A later.
            if let Some((prior_sid, prior_ep)) = prior_ownership
                && prior_sid != stream.id
                && let Some(coord) = self.coordinator.lock().clone()
                && let Err(e) = coord.release_stream_owner(&prior_sid, prior_ep)
            {
                if let Err(e2) = coord.release_stream_owner(&stream.id, ep) {
                    crate::log_error!(
                        "RTMP: failed to roll back new ownership for '{}' after prior \
                         release failure from {peer}: {e2:?}",
                        stream.id
                    );
                }
                let mut failed = pub_row.clone();
                failed.active = false;
                let _ = self.db.publisher_update(&failed.id, &failed);
                if let Some(ref prior) = old_pub
                    && !self.restore_publisher_row(prior)
                {
                    crate::log_error!(
                        "RTMP: publish rollback failed — prior publisher row remains inactive from {peer}"
                    );
                }
                crate::log_warn!(
                    "RTMP: publish rejected — prior ownership release failed for '{prior_sid}' \
                     (epoch={prior_ep}) from {peer}: {e:?}"
                );
                return Err(AuthFailureKind::Operational);
            }
            self.ownership_epochs
                .lock()
                .insert(conn, (stream.id.clone(), ep));
        }

        let stream_id = stream.id.clone();

        let mut guard = self.conns.lock();
        let cs = guard.entry(conn).or_default();
        cs.publisher = Some(pub_row);
        cs.stream_id = stream_id;
        if replacing_publisher {
            cs.publisher_last_stats_at = None;
            cs.publisher_bytes_at_last_stats = 0;
            cs.publisher_stats_reset_pending = true;
            self.publisher_stats_generation
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }

        crate::log_info!(
            "RTMP: publish authorized stream='{}' publisher session={} from {peer}",
            stream.id,
            cs.publisher.as_ref().map(|p| p.id.as_str()).unwrap_or("")
        );
        Ok(())
    }

    fn try_authorize_play(
        &self,
        conn: ConnId,
        app: &str,
        stream_key: &str,
    ) -> Result<(), AuthFailureKind> {
        let peer = self.peer_for(conn);
        crate::log_info!("RTMP: play request app='{app}' key=<redacted> from {peer}");

        let (viewer, stream) = match self.db.viewer_and_stream_by_play_key(stream_key) {
            DbLookup::Ok(pair) => pair,
            DbLookup::Missing => {
                crate::log_warn!(
                    "RTMP: play rejected — invalid play_key for app='{app}' from {peer}"
                );
                return Err(AuthFailureKind::Credential);
            }
            DbLookup::Failed => {
                crate::log_warn!("RTMP: play rejected — stream missing for play_key from {peer}");
                return Err(AuthFailureKind::Operational);
            }
        };
        if self.deleted_streams.lock().contains(&stream.id) {
            crate::log_warn!(
                "RTMP: play rejected — stream '{}' is being deleted from {peer}",
                stream.id
            );
            return Err(AuthFailureKind::RecognizedKey);
        }
        if !stream.enabled {
            crate::log_warn!(
                "RTMP: play rejected — stream '{}' is disabled from {peer}",
                stream.id
            );
            return Err(AuthFailureKind::RecognizedKey);
        }
        if stream.app != app {
            crate::log_warn!(
                "RTMP: play rejected — key belongs to app='{}', requested app='{app}' from {peer}",
                stream.app
            );
            return Err(AuthFailureKind::Credential);
        }

        #[cfg(feature = "cluster")]
        if let Some(coord) = self.coordinator.lock().clone()
            && let Some(mgr) = coord.cluster_manager()
            && !mgr.should_accept_new_play()
        {
            crate::log_warn!(
                "RTMP: play rejected — cluster admission unavailable for stream '{}' from {peer}",
                stream.id
            );
            return Err(AuthFailureKind::Operational);
        }

        let player_id = match keygen::keygen_stream_key(PREFIX_PLAY_KEY) {
            Ok(id) => id,
            Err(e) => {
                crate::log_warn!(
                    "RTMP: play rejected — session id generation failed from {peer}: {e}"
                );
                return Err(AuthFailureKind::Operational);
            }
        };

        let player_row = Player {
            id: player_id,
            stream_id: stream.id.clone(),
            viewer_id: viewer.id.clone(),
            app: app.to_string(),
            stream_name: stream.name.clone(),
            active: true,
            connected_at: crate::db::now_ts(),
            ..Default::default()
        };

        let old_player = {
            let guard = self.conns.lock();
            guard.get(&conn).and_then(|cs| cs.player.clone())
        };
        if let Some(mut prior) = old_player.clone() {
            prior.active = false;
            let prior_id = prior.id.clone();
            if !self.db.player_update(&prior_id, &prior) {
                crate::log_warn!(
                    "RTMP: play rejected — failed to deactivate prior player row from {peer}"
                );
                return Err(AuthFailureKind::Operational);
            }
            // Defer remote unsubscribe until the replacement player slot is acquired —
            // otherwise a failed switch would leave the prior stream unsubscribed.
        }

        #[cfg(feature = "cluster")]
        {
            // Heartbeats carry per-viewer session counts so the documented
            // per-play-key cap holds cluster-wide (local SQLite alone would
            // admit MAX × node_count). Soft: races within one heartbeat
            // interval can still briefly overshoot.
            if let Some(coord) = self.coordinator.lock().clone()
                && let Some(mgr) = coord.cluster_manager()
            {
                let local = self.db.player_active_count_for_viewer(&viewer.id);
                let remote = mgr.remote_viewer_session_count_cached(&viewer.id);
                if local.saturating_add(remote) >= crate::db::MAX_CONNECTIONS_PER_PLAY_KEY as u64 {
                    if let Some(ref prior) = old_player
                        && !self.restore_player_row(prior)
                    {
                        crate::log_error!(
                            "RTMP: play rollback failed — prior player row not restored from {peer}"
                        );
                    }
                    crate::log_warn!(
                        "RTMP: play rejected — cluster-wide connection limit ({}) reached for play key from {peer}",
                        crate::db::MAX_CONNECTIONS_PER_PLAY_KEY
                    );
                    return Err(AuthFailureKind::RecognizedKey);
                }
            }
        }

        if !self.db.player_try_acquire(&player_row) {
            if let Some(ref prior) = old_player
                && !self.restore_player_row(prior)
            {
                crate::log_error!(
                    "RTMP: play rollback failed — prior player row not restored from {peer}"
                );
            }
            crate::log_warn!(
                "RTMP: play rejected — connection limit ({}) reached for play key from {peer}",
                crate::db::MAX_CONNECTIONS_PER_PLAY_KEY
            );
            return Err(AuthFailureKind::RecognizedKey);
        }

        let player_id = player_row.id.clone();
        let stream_id = stream.id.clone();
        let viewer_id = viewer.id.clone();
        let replacing_player = old_player.is_some();

        {
            let mut guard = self.conns.lock();
            let cs = guard.entry(conn).or_default();
            cs.player = Some(player_row);
            cs.viewer_id = viewer_id;
            if cs.publisher.is_none() || cs.stream_id.is_empty() {
                cs.stream_id = stream_id.clone();
            }
            if replacing_player {
                cs.player_last_stats_at = None;
                cs.player_bytes_at_last_stats = 0;
                cs.player_stats_reset_pending = true;
                self.player_stats_generation
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
        }

        #[cfg(feature = "cluster")]
        {
            // Remote refs are owned by the player session id. A replacement
            // session (also on the same stream) must release the prior id's
            // ref and add its own; `add`/`remove` are idempotent per id.
            if let Some(ref prior) = old_player {
                self.maybe_unsubscribe_remote_play(&prior.id, &prior.stream_id);
            }
            if let Some(coord) = self.coordinator.lock().clone()
                && let Some(mgr) = coord.cluster_manager()
            {
                mgr.notify_play_subscription(&player_id, app, &stream.id);
            }
        }

        crate::log_info!(
            "RTMP: play accepted stream='{}' player session={player_id} from {peer}",
            stream.id
        );
        Ok(())
    }

    /// Authorizes a play on the calling (RTMP) thread when the answer needs
    /// no database round trip: the key is in [`Db::cached_play_key`]'s
    /// up-to-date snapshot, the connection holds no player session yet, and
    /// HA clustering is off. The session's slot is reserved in memory and
    /// its row is returned for [`Self::persist_fast_play`] to write later;
    /// `None` means "ask the worker", never "deny" (every rejection path,
    /// and its rate-limit bookkeeping, stays on the worker).
    pub fn try_fast_authorize_play(
        &self,
        conn: ConnId,
        app: &str,
        stream_key: &str,
    ) -> Option<Player> {
        #[cfg(feature = "cluster")]
        if self.cluster_manager().is_some() {
            return None;
        }
        if !keygen::is_valid_access_key(stream_key) {
            return None;
        }
        let pair = self.db.cached_play_key(stream_key)?;
        let (viewer, stream) = &*pair;
        if !stream.enabled || stream.app != app {
            return None;
        }
        let (remote_ip, peer) = self.remote_ip_and_peer(conn);
        let rate_key = Self::auth_rate_key(conn, &remote_ip, "play");
        if self.is_auth_rate_limited(&rate_key) {
            return None;
        }
        let player_id = keygen::keygen_stream_key(PREFIX_PLAY_KEY).ok()?;
        let player_row = Player {
            id: player_id,
            stream_id: stream.id.clone(),
            viewer_id: viewer.id.clone(),
            app: app.to_string(),
            stream_name: stream.name.clone(),
            active: true,
            connected_at: crate::db::now_ts(),
            ..Default::default()
        };
        {
            // Held while the session is installed, so a delete marked right
            // now either is seen here or finds the session to drain. Nothing
            // else holds both locks, so this nesting can't invert an order.
            let deleted = self.deleted_streams.lock();
            if deleted.contains(&stream.id) {
                return None;
            }
            let mut guard = self.conns.lock();
            let cs = guard.entry(conn).or_default();
            if cs.player.is_some() || !self.db.player_reserve(&viewer.id) {
                return None;
            }
            cs.player = Some(player_row.clone());
            cs.viewer_id = viewer.id.clone();
            if cs.publisher.is_none() || cs.stream_id.is_empty() {
                cs.stream_id = stream.id.clone();
            }
        }
        self.clear_auth_failures(&rate_key);
        self.pending_fast_play_rows
            .lock()
            .insert(player_row.id.clone());
        crate::log_info!(
            "RTMP: play accepted stream='{}' player session={} from {peer}",
            stream.id,
            player_row.id
        );
        Some(player_row)
    }

    /// Authorizes a publish on the calling (RTMP) thread when the answer
    /// needs no database round trip, like [`Self::try_fast_authorize_play`]:
    /// the key is in [`Db::cached_publish_key`]'s up-to-date snapshot, the
    /// connection isn't publishing yet, no local connection holds a
    /// publisher for the stream, and HA clustering is off. The row is
    /// returned for [`Self::persist_fast_publish`], which still has the
    /// database confirm the stream has no other active publisher. `None`
    /// means "ask the worker", never "deny".
    pub fn try_fast_authorize_publish(
        &self,
        conn: ConnId,
        app: &str,
        stream_key: &str,
    ) -> Option<Publisher> {
        #[cfg(feature = "cluster")]
        if self.cluster_manager().is_some() {
            return None;
        }
        if !keygen::is_valid_access_key(stream_key) {
            return None;
        }
        let stream = self.db.cached_publish_key(stream_key)?;
        if !stream.enabled || stream.app != app {
            return None;
        }
        let (remote_ip, peer) = self.remote_ip_and_peer(conn);
        let rate_key = Self::auth_rate_key(conn, &remote_ip, "publish");
        if self.is_auth_rate_limited(&rate_key) {
            return None;
        }
        let pub_id = keygen::keygen_stream_key(PREFIX_PUBLISH_KEY).ok()?;
        let pub_row = Publisher {
            id: pub_id,
            stream_id: stream.id.clone(),
            app: app.to_string(),
            stream_name: stream.name.clone(),
            active: true,
            connected_at: crate::db::now_ts(),
            ..Default::default()
        };
        // Standalone ownership is local bookkeeping only (epoch 1, see
        // `StateCoordinator::acquire_stream_owner`).
        let record_ownership = self.coordinator.lock().is_some();
        {
            // Same lock nesting as `try_fast_authorize_play`.
            let deleted = self.deleted_streams.lock();
            if deleted.contains(&stream.id) {
                return None;
            }
            let mut guard = self.conns.lock();
            let stream_taken = guard.values().any(|cs| {
                cs.publisher
                    .as_ref()
                    .is_some_and(|p| p.stream_id == stream.id)
            });
            let being_replaced = self
                .displaced_publishers
                .lock()
                .values()
                .any(|displaced| displaced.stream_id == stream.id);
            let cs = guard.entry(conn).or_default();
            if stream_taken || being_replaced || cs.publisher.is_some() {
                return None;
            }
            if record_ownership {
                let mut epochs = self.ownership_epochs.lock();
                if epochs.contains_key(&conn) {
                    return None;
                }
                epochs.insert(conn, (stream.id.clone(), 1));
            }
            cs.publisher = Some(pub_row.clone());
            cs.stream_id = stream.id.clone();
        }
        self.clear_auth_failures(&rate_key);
        crate::log_info!(
            "RTMP: publish authorized stream='{}' publisher session={} from {peer}",
            stream.id,
            pub_row.id
        );
        Some(pub_row)
    }

    /// Takes back a [`Self::try_fast_authorize_publish`] admission whose row
    /// could not be queued for writing.
    pub fn cancel_fast_publish(&self, conn: ConnId, row: &Publisher) {
        self.drop_fast_publisher(conn, row);
    }

    /// Clears `row` from `conn` (and the ownership entry it recorded) if the
    /// connection still holds it.
    fn drop_fast_publisher(&self, conn: ConnId, row: &Publisher) {
        let mut guard = self.conns.lock();
        if let Some(cs) = guard.get_mut(&conn)
            && cs.publisher.as_ref().is_some_and(|p| p.id == row.id)
        {
            cs.publisher = None;
            // Mirror release_publisher / cancel_fast_play: keep stream_id
            // aligned with any surviving player so process_server_connections
            // does not retarget relay_key onto the cancelled publish route.
            if let Some(ref player) = cs.player {
                cs.stream_id = player.stream_id.clone();
            } else {
                cs.stream_id.clear();
            }
        }
        drop(guard);
        let mut epochs = self.ownership_epochs.lock();
        if epochs
            .get(&conn)
            .is_some_and(|(stream_id, _)| *stream_id == row.stream_id)
        {
            epochs.remove(&conn);
        }
    }

    /// Writes the row of a publish admitted by
    /// [`Self::try_fast_authorize_publish`], on the auth worker ahead of the
    /// connection's `on_close`. The database still enforces one active
    /// publisher per stream: if another one got there first (a publish the
    /// worker was already handling when this one was admitted), or the
    /// write fails, this publisher is disconnected. If the session was
    /// dropped while the write was queued, the new row is deactivated.
    pub fn persist_fast_publish(&self, conn: ConnId, row: &Publisher) {
        if !self.db.publisher_try_acquire(row) {
            crate::log_warn!(
                "RTMP: publish revoked — stream '{}' already has an active publisher \
                 or the session could not be recorded; closing conn={conn}",
                row.stream_id
            );
            self.drop_fast_publisher(conn, row);
            self.pending_force_close.lock().insert(conn);
            return;
        }
        let still_held = self
            .conns
            .lock()
            .get(&conn)
            .and_then(|cs| cs.publisher.as_ref())
            .is_some_and(|p| p.id == row.id);
        if !still_held {
            let mut inactive = row.clone();
            inactive.active = false;
            if !self.db.publisher_update(&inactive.id, &inactive) {
                if self.db.publisher_exists(&inactive.id) {
                    self.pending_deactivations
                        .lock()
                        .push(PendingDeactivation::Publisher(inactive));
                }
                crate::log_error!("dropped publisher deactivation queued session={}", row.id);
            }
        }
    }

    /// Takes back a [`Self::try_fast_authorize_play`] admission whose row
    /// could not be queued for writing.
    pub fn cancel_fast_play(&self, conn: ConnId, row: &Player) {
        let mut guard = self.conns.lock();
        if let Some(cs) = guard.get_mut(&conn)
            && cs.player.as_ref().is_some_and(|p| p.id == row.id)
        {
            cs.player = None;
            // Mirror release_player: drop the orphan viewer_id so a later HTTP
            // revoke cannot kick a still-authorized publisher on this socket,
            // and keep stream_id aligned with any surviving publisher role.
            cs.viewer_id.clear();
            if let Some(ref pub_row) = cs.publisher {
                cs.stream_id = pub_row.stream_id.clone();
            } else {
                cs.stream_id.clear();
            }
        }
        drop(guard);
        self.pending_fast_play_rows.lock().remove(&row.id);
        self.db.player_cancel_reservation(&row.viewer_id);
    }

    /// Writes the row of a play admitted by [`Self::try_fast_authorize_play`].
    /// Runs on the auth worker, ahead of the connection's `on_close` (both go
    /// through its queue in order). If the write fails, the viewer is
    /// disconnected: it was told "allowed" for a session with no row behind
    /// it. If the session was dropped while the write was queued (a stream
    /// delete abandoning its viewers), the new row is deactivated at once.
    pub fn persist_fast_play(&self, conn: ConnId, row: &Player) {
        if !self.db.player_insert_reserved(row) {
            crate::log_error!(
                "RTMP: failed to record player session={} stream='{}'; closing conn={conn}",
                row.id,
                row.stream_id
            );
            {
                let mut guard = self.conns.lock();
                if let Some(cs) = guard.get_mut(&conn)
                    && cs.player.as_ref().is_some_and(|p| p.id == row.id)
                {
                    cs.player = None;
                }
            }
            self.pending_fast_play_rows.lock().remove(&row.id);
            self.pending_force_close.lock().insert(conn);
            return;
        }
        let still_held = self
            .conns
            .lock()
            .get(&conn)
            .and_then(|cs| cs.player.as_ref())
            .is_some_and(|p| p.id == row.id);
        if !still_held {
            let mut inactive = row.clone();
            inactive.active = false;
            if !self.db.player_update(&inactive.id, &inactive) {
                if self.db.player_exists(&inactive.id) {
                    self.pending_deactivations
                        .lock()
                        .push(PendingDeactivation::Player(inactive));
                }
                crate::log_error!("dropped player deactivation queued session={}", row.id);
            }
        }
        self.pending_fast_play_rows.lock().remove(&row.id);
    }

    #[cfg(feature = "cluster")]
    fn maybe_unsubscribe_remote_play(&self, session: &str, stream_id: &str) {
        let app = match self.db.stream_get(stream_id) {
            DbLookup::Ok(s) => s.app,
            _ => "live".to_string(),
        };
        if let Some(coord) = self.coordinator.lock().clone()
            && let Some(mgr) = coord.cluster_manager()
        {
            #[cfg(test)]
            self.remote_play_unsubscribes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            mgr.notify_play_unsubscribe(session, &app, stream_id);
        }
    }
}

impl RtmpEventHandler for DbRtmpBridge {
    fn on_connect(&self, conn: ConnId, remote_addr: &str) {
        // Use entry(...).or_default() so a publish/play callback that already ran
        // during the same poll() tick keeps its ConnState — insert() would wipe
        // an authorized publisher/player and leave a ghost active row in the DB.
        let mut conns = self.conns.lock();
        let cs = conns.entry(conn).or_default();
        cs.remote_addr = remote_addr.to_string();
        cs.remote_ip = remote_ip_of(remote_addr);
        cs.connected_at.get_or_insert_with(Instant::now);
        drop(conns);
        crate::log_info!("RTMP: new connection {conn} from {remote_addr}");
    }

    fn authorize_publish(&self, conn: ConnId, app: &str, stream_key: &str) -> Result<(), ()> {
        let (remote_ip, peer) = self.remote_ip_and_peer(conn);
        let rate_key = Self::auth_rate_key(conn, &remote_ip, "publish");
        if self.is_auth_rate_limited(&rate_key) {
            crate::log_warn!(
                "RTMP: publish rejected — auth rate limit exceeded conn={conn} from {peer}"
            );
            return Err(());
        }
        match self.try_authorize_publish(conn, app, stream_key) {
            Ok(()) => {
                self.clear_auth_failures(&rate_key);
                Ok(())
            }
            Err(kind) => {
                if kind.consumes_auth_budget() {
                    self.record_auth_failure(&rate_key);
                }
                Err(())
            }
        }
    }

    fn authorize_play(&self, conn: ConnId, app: &str, stream_key: &str) -> Result<(), ()> {
        let (remote_ip, peer) = self.remote_ip_and_peer(conn);
        let rate_key = Self::auth_rate_key(conn, &remote_ip, "play");
        if self.is_auth_rate_limited(&rate_key) {
            crate::log_warn!(
                "RTMP: play rejected — auth rate limit exceeded conn={conn} from {peer}"
            );
            return Err(());
        }
        match self.try_authorize_play(conn, app, stream_key) {
            Ok(()) => {
                self.clear_auth_failures(&rate_key);
                Ok(())
            }
            Err(kind) => {
                if kind.consumes_auth_budget() {
                    self.record_auth_failure(&rate_key);
                }
                Err(())
            }
        }
    }

    fn on_frame(&self, conn: ConnId, frame: &FrameInfo) -> bool {
        let _ = conn;
        match frame.kind {
            FrameKind::Video => crate::log_debug!(
                "RTMP: VIDEO frame ts={} size={} codec={}",
                frame.timestamp,
                frame.size,
                frame.codec
            ),
            FrameKind::Audio => crate::log_debug!(
                "RTMP: AUDIO frame ts={} size={} codec={}",
                frame.timestamp,
                frame.size,
                frame.codec
            ),
        }
        true
    }

    fn on_close(&self, conn: ConnId) {
        // Deliberately do NOT clear auth_failures here: it is keyed by remote
        // IP (not ConnId) precisely so a client can't reset the brute-force
        // window by reconnecting. Entries expire naturally via the sliding
        // window in is_auth_rate_limited/record_auth_failure.
        let _ = self.pending_force_close.lock().remove(&conn);
        let cs = self.conns.lock().remove(&conn);
        let Some(cs) = cs else {
            crate::log_warn!("RTMP: on_close for untracked connection {conn}");
            return;
        };
        let peer = peer_label(&cs).to_string();
        let had_role = cs.publisher.is_some() || cs.player.is_some();

        if let Some(mut pub_row) = cs.publisher {
            pub_row.active = false;
            if self.db.publisher_update(&pub_row.id, &pub_row) {
                crate::log_info!(
                    "RTMP: publisher disconnected: stream={} session={} from {peer}",
                    pub_row.stream_id,
                    pub_row.id
                );
            } else {
                crate::log_error!(
                    "RTMP: failed to deactivate publisher on close: stream={} session={} from {peer}",
                    pub_row.stream_id,
                    pub_row.id
                );
                // The connection state is gone, so no later lifecycle event
                // would retry this write: queue the row instead of leaking an
                // `active=1` publisher that blocks every later publish.
                self.pending_deactivations
                    .lock()
                    .push(PendingDeactivation::Publisher(pub_row));
            }
        }

        self.try_release_ownership_for_conn(conn);

        if let Some(mut player_row) = cs.player {
            #[cfg(feature = "cluster")]
            self.maybe_unsubscribe_remote_play(&player_row.id, &player_row.stream_id);
            player_row.active = false;
            if self.db.player_update(&player_row.id, &player_row) {
                crate::log_info!(
                    "RTMP: player disconnected: stream={} session={} from {peer}",
                    player_row.stream_id,
                    player_row.id
                );
            } else {
                crate::log_error!(
                    "RTMP: failed to deactivate player on close: stream={} session={} from {peer}",
                    player_row.stream_id,
                    player_row.id
                );
                // Same as the publisher row above: without a retry the row
                // would keep `active=1` and hold a viewer slot forever.
                self.pending_deactivations
                    .lock()
                    .push(PendingDeactivation::Player(player_row));
            }
        } else if !had_role {
            // No authorized role — still record the TCP close for auditability
            // (matches srt-live-server logging accepted peers that never stream).
            // Say how long it lived: a client that keeps reconnecting and
            // dropping within a second is failing the RTMP setup, and the
            // librtmp2 close line just before this one says why.
            let closed_at = cs.closed_at.unwrap_or_else(Instant::now);
            let lifetime = cs
                .connected_at
                .map(|t| {
                    format!(
                        " after {} ms",
                        closed_at.saturating_duration_since(t).as_millis()
                    )
                })
                .unwrap_or_default();
            crate::log_info!(
                "RTMP: connection closed {conn} from {peer}{lifetime} without publish/play"
            );
        }
    }
}

impl DbRtmpBridge {
    /// Record when the poll loop saw `conn` close, before `on_close` is
    /// queued behind pending authorizations.
    pub(crate) fn mark_closed(&self, conn: ConnId) {
        if let Some(cs) = self.conns.lock().get_mut(&conn) {
            cs.closed_at.get_or_insert_with(Instant::now);
        }
    }

    // Compiled for both standalone and cluster builds: a standalone node still
    // records a per-connection ownership epoch on publish, so the entry must be
    // removed on close/release to keep `ownership_epochs` bounded.
    fn try_release_ownership_for_conn(&self, conn: ConnId) {
        let entry = self.ownership_epochs.lock().remove(&conn);
        if let Some((stream_id, epoch)) = entry {
            self.release_ownership_entry(stream_id, epoch);
        }
    }

    /// Release ownership for `conn` only when its current entry still names
    /// `expected_stream`.
    ///
    /// The entry is removed under the same lock that checks it: a
    /// same-connection republish can install a different stream between an
    /// unlocked check and the release, and releasing that entry would strip
    /// fencing from a live publisher. A newer epoch for the *same* stream is
    /// still this connection's ownership and is released too.
    fn try_release_ownership_for_conn_if_stream(&self, conn: ConnId, expected_stream: &str) {
        let entry = {
            let mut epochs = self.ownership_epochs.lock();
            match epochs.get(&conn) {
                Some((stream_id, _)) if stream_id == expected_stream => epochs.remove(&conn),
                _ => None,
            }
        };
        if let Some((stream_id, epoch)) = entry {
            self.release_ownership_entry(stream_id, epoch);
        }
    }

    fn release_ownership_entry(&self, stream_id: String, epoch: u64) {
        let Some(coord) = self.coordinator.lock().clone() else {
            return;
        };
        match coord.release_stream_owner(&stream_id, epoch) {
            Ok(()) => {}
            Err(e) => {
                crate::log_error!(
                    "RTMP: failed to release stream ownership stream={stream_id} epoch={epoch}: {e}"
                );
                #[cfg(feature = "cluster")]
                self.pending_ownership_releases
                    .lock()
                    .push((stream_id, epoch));
            }
        }
    }

    /// Retry ownership releases that failed during `on_close`.
    #[cfg(feature = "cluster")]
    pub fn retry_pending_ownership_releases(&self) {
        let pending: Vec<(String, u64)> =
            self.pending_ownership_releases.lock().drain(..).collect();
        if pending.is_empty() {
            return;
        }
        let Some(coord) = self.coordinator.lock().clone() else {
            self.pending_ownership_releases.lock().extend(pending);
            return;
        };
        for (stream_id, epoch) in pending {
            match coord.release_stream_owner(&stream_id, epoch) {
                Ok(()) => {}
                Err(e) => {
                    crate::log_warn!(
                        "RTMP: pending ownership release still failing for stream={stream_id} \
                         epoch={epoch}: {e}"
                    );
                    self.pending_ownership_releases
                        .lock()
                        .push((stream_id, epoch));
                }
            }
        }
    }

    /// Retry publisher/player deactivations that failed during `on_close`.
    ///
    /// `on_close` is the last chance to clear the `active=1` flag of a row
    /// whose connection is gone. When the write fails there is no later
    /// lifecycle event that would retry it, so the row is queued and retried
    /// here — otherwise it would keep `active=1` until the next server start
    /// and block every later publish to that stream.
    pub fn retry_pending_deactivations(&self) {
        if self.pending_deactivations.lock().is_empty() {
            return;
        }
        {
            let mut last = self.last_deactivation_retry.lock();
            if let Some(at) = *last
                && at.elapsed() < DEACTIVATION_RETRY_INTERVAL
            {
                return;
            }
            *last = Some(Instant::now());
        }
        let pending: Vec<PendingDeactivation> = {
            let mut queue = self.pending_deactivations.lock();
            let n = queue.len().min(MAX_PENDING_DEACTIVATION_BATCH);
            queue.drain(..n).collect()
        };
        for row in pending {
            let (kind, stream_id, session_id) = row.describe();
            match row.deactivate(&self.db) {
                DeactivationOutcome::Done => {
                    crate::log_info!(
                        "RTMP: {kind} deactivated on retry: stream={stream_id} session={session_id}"
                    );
                }
                DeactivationOutcome::Gone => {
                    crate::log_info!(
                        "RTMP: {kind} row already gone: stream={stream_id} session={session_id}"
                    );
                }
                DeactivationOutcome::Failed => {
                    crate::log_warn!(
                        "RTMP: pending {kind} deactivation still failing for stream={stream_id} \
                         session={session_id}"
                    );
                    self.pending_deactivations.lock().push(row);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn test_bridge(db: Arc<Db>) -> DbRtmpBridge {
        DbRtmpBridge::new(db, Arc::new(Mutex::new(HashSet::new())))
    }

    fn sample_stream(id: &str, pub_key: &str, play_key: &str) -> crate::db::Stream {
        crate::db::Stream {
            id: id.to_string(),
            name: format!("{id} name"),
            app: "live".to_string(),
            publish_key: crate::keygen::test_pad_access_key(pub_key),
            play_key: crate::keygen::test_pad_access_key(play_key),
            stats_key: crate::keygen::test_pad_access_key(&format!("stats_{id}")),
            enabled: true,
            created_at: crate::db::now_ts(),
        }
    }

    fn add_stream_with_player(
        db: &Db,
        id: &str,
        pub_key: &str,
        play_key: &str,
    ) -> crate::db::Stream {
        let s = sample_stream(id, pub_key, play_key);
        db.stream_add(&s).unwrap();
        s
    }

    #[test]
    fn remote_ip_canonicalizes_ipv4_mapped_ipv6() {
        assert_eq!(remote_ip_of("203.0.113.7:5000"), "203.0.113.7");
        assert_eq!(remote_ip_of("[2001:db8::7]:5000"), "2001:db8::7");
        assert_eq!(remote_ip_of("[::ffff:203.0.113.7]:5000"), "203.0.113.7");
    }

    #[test]
    fn retag_stream_epoch_updates_only_matching_connections() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);
        bridge.ownership_epochs.lock().insert(1, ("s1".into(), 1));
        bridge.ownership_epochs.lock().insert(2, ("s1".into(), 2));
        bridge
            .ownership_epochs
            .lock()
            .insert(3, ("other".into(), 7));

        assert!(bridge.retag_stream_epoch("s1", 9));
        assert!(!bridge.retag_stream_epoch("closed", 9));

        let epochs = bridge.ownership_epochs.lock();
        assert_eq!(epochs.get(&1).unwrap().1, 9);
        assert_eq!(epochs.get(&2).unwrap().1, 9);
        assert_eq!(epochs.get(&3).unwrap().1, 7);
        drop(epochs);
        assert_eq!(bridge.ownership_epoch_for_stream("s1"), Some(9));
    }

    #[test]
    fn legacy_short_keys_cannot_use_fast_auth_path() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let short_pub = "a".to_string();
        let short_play = "b".to_string();
        let s = crate::db::Stream {
            id: "legacy".to_string(),
            name: "Legacy".to_string(),
            app: "live".to_string(),
            publish_key: short_pub.clone(),
            play_key: short_play.clone(),
            stats_key: "c".to_string(),
            enabled: true,
            created_at: crate::db::now_ts(),
        };
        db.stream_add(&s).unwrap();
        db.refresh_key_cache();
        let bridge = test_bridge(Arc::clone(&db));
        assert!(
            bridge
                .try_fast_authorize_play(1, "live", &short_play)
                .is_none(),
            "fast play auth must not bypass MIN_ACCESS_KEY_LEN"
        );
        assert!(
            bridge
                .try_fast_authorize_publish(1, "live", &short_pub)
                .is_none(),
            "fast publish auth must not bypass MIN_ACCESS_KEY_LEN"
        );
        assert!(
            bridge.authorize_play(1, "live", &short_play).is_err(),
            "slow play auth must reject legacy short keys"
        );
        assert!(
            bridge.authorize_publish(1, "live", &short_pub).is_err(),
            "slow publish auth must reject legacy short keys"
        );
    }

    #[test]
    fn play_key_cannot_authorize_publish_on_another_stream() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let shared_key = "shared_access_key_with_sufficient_length01";
        let stream_a = crate::db::Stream {
            id: "stream_a".to_string(),
            name: "Stream A".to_string(),
            app: "live".to_string(),
            publish_key: shared_key.to_string(),
            play_key: "play_a_key_with_sufficient_length_here01".to_string(),
            stats_key: "stats_a_key_with_sufficient_length_here01".to_string(),
            enabled: true,
            created_at: crate::db::now_ts(),
        };
        db.stream_add(&stream_a).unwrap();

        let stream_b = crate::db::Stream {
            id: "stream_b".to_string(),
            name: "Stream B".to_string(),
            app: "live".to_string(),
            publish_key: "pub_b_key_with_sufficient_length_here01".to_string(),
            play_key: shared_key.to_string(),
            stats_key: "stats_b_key_with_sufficient_length_here01".to_string(),
            enabled: true,
            created_at: crate::db::now_ts(),
        };
        assert!(
            db.stream_add(&stream_b).is_err(),
            "global key uniqueness must block play_key/publish_key reuse across streams"
        );

        let bridge = test_bridge(db);
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(
            bridge.authorize_play(1, "live", shared_key).is_err(),
            "stream B was not created, so the shared key must not authorize play"
        );
        assert!(
            bridge.authorize_publish(1, "live", shared_key).is_ok(),
            "shared key still authorizes publish only on stream A"
        );
        assert_eq!(bridge.stream_id_for_conn(1), "stream_a");
    }

    #[test]
    fn auth_failure_map_saturation_does_not_reset_rate_limited_ip() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);
        let victim_ip = "203.0.113.9";

        for conn in 0..RTMP_AUTH_MAX_FAILURES as u64 {
            bridge.on_connect(conn, &format!("{victim_ip}:1935"));
            assert!(bridge.authorize_publish(conn, "live", "bogus").is_err());
        }
        assert!(bridge.is_auth_rate_limited(&format!("{victim_ip}:publish")));

        let now = Instant::now();
        let stale = now - Duration::from_secs(1);
        {
            let mut guard = bridge.auth_failures.lock();
            for i in 0..MAX_TRACKED_AUTH_FAILURE_KEYS {
                guard.insert(format!("198.51.100.{i}"), vec![stale]);
            }
        }

        bridge.on_connect(9_999, "198.51.100.254:1935");
        assert!(
            bridge.authorize_publish(9_999, "live", "bogus").is_err(),
            "new IP should still be rejected, but must not evict the victim bucket"
        );

        bridge.on_connect(10_000, &format!("{victim_ip}:1935"));
        assert!(
            bridge.is_auth_rate_limited(&format!("{victim_ip}:publish")),
            "victim IP must stay throttled after auth-failure map saturation"
        );
        assert!(
            bridge.authorize_publish(10_000, "live", "bogus").is_err(),
            "rate-limited victim must not get a fresh brute-force window"
        );
    }

    #[test]
    fn saturated_auth_failure_map_does_not_gate_unseen_sources() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(db);
        let now = Instant::now();

        {
            let mut guard = bridge.auth_failures.lock();
            for i in 0..MAX_TRACKED_AUTH_FAILURE_KEYS {
                guard.insert(format!("198.51.100.{i}"), vec![now; RTMP_AUTH_MAX_FAILURES]);
            }
        }

        // A source without a bucket is not pre-emptively throttled...
        let unseen_ip = "203.0.113.200";
        bridge.on_connect(9_999, &format!("{unseen_ip}:1935"));
        assert!(
            !bridge.is_auth_rate_limited(&format!("{unseen_ip}:publish")),
            "a full auth-failure map must not fail closed for unseen sources"
        );
        // ...so its credentials are still verified: a valid key is admitted
        // even while the tracker is saturated and every bucket is throttled.
        assert!(
            bridge
                .authorize_publish(9_999, "live", &s.publish_key)
                .is_ok(),
            "a valid publisher must not be denied because the failure map is full"
        );

        // A failed attempt from another unseen source is still rejected by the
        // credential check and does not evict an actively throttled bucket.
        bridge.on_connect(10_000, "203.0.113.201:1935");
        assert!(bridge.authorize_publish(10_000, "live", "bogus").is_err());
        assert_eq!(
            bridge.auth_failures.lock().len(),
            MAX_TRACKED_AUTH_FAILURE_KEYS,
            "saturation must not evict buckets that are still throttled"
        );
    }

    #[test]
    fn ipv6_auth_failures_aggregate_per_slash_64() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(db);
        let first = "[2001:db8:1:2::1]:1935";
        for conn in 0..RTMP_AUTH_MAX_FAILURES as u64 {
            bridge.on_connect(conn, first);
            assert!(bridge.authorize_publish(conn, "live", "bogus").is_err());
        }

        // A different address inside the same /64 shares the bucket, so even a
        // valid key is refused there...
        let same_prefix = "[2001:db8:1:2:abcd::9]:1935";
        let same_prefix_ip = remote_ip_of(same_prefix);
        let same_prefix_key = DbRtmpBridge::auth_rate_key(100, &same_prefix_ip, "publish");
        bridge.on_connect(100, same_prefix);
        assert!(
            bridge.is_auth_rate_limited(&same_prefix_key),
            "IPv6 sources must be aggregated per /64"
        );
        assert!(
            bridge
                .authorize_publish(100, "live", &s.publish_key)
                .is_err()
        );

        // ...while another /64 is unaffected and can still publish.
        let other_prefix = "[2001:db8:1:3::1]:1935";
        let other_prefix_ip = remote_ip_of(other_prefix);
        let other_prefix_key = DbRtmpBridge::auth_rate_key(101, &other_prefix_ip, "publish");
        bridge.on_connect(101, other_prefix);
        assert!(!bridge.is_auth_rate_limited(&other_prefix_key));
        assert!(
            bridge
                .authorize_publish(101, "live", &s.publish_key)
                .is_ok()
        );
    }

    #[test]
    fn publish_failures_count_toward_auth_rate_limit_when_remote_ip_known() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);
        let ip = "203.0.113.7:1935";

        for conn in 0..RTMP_AUTH_MAX_FAILURES as u64 {
            bridge.on_connect(conn, ip);
            assert!(bridge.authorize_publish(conn, "live", "bogus").is_err());
        }

        bridge.on_connect(RTMP_AUTH_MAX_FAILURES as u64, ip);
        assert!(bridge.is_auth_rate_limited(&format!("{}:publish", remote_ip_of(ip))));
    }

    #[test]
    fn publish_before_on_connect_uses_per_conn_auth_rate_limit() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);
        let ip = "203.0.113.7:1935";
        const CONN: ConnId = 1;

        for _ in 0..RTMP_AUTH_MAX_FAILURES {
            assert!(
                bridge.authorize_publish(CONN, "live", "bogus").is_err(),
                "each failed attempt must reuse the same connection id"
            );
        }
        let conn_key = format!("conn:{CONN}:publish");
        assert!(
            bridge.is_auth_rate_limited(&conn_key),
            "a single connection must be throttled after exhausting its auth budget"
        );
        assert!(
            bridge.authorize_publish(CONN, "live", "bogus").is_err(),
            "rate-limited connection should be rejected"
        );

        // A different connection id still gets a fresh bucket before on_connect.
        assert!(bridge.authorize_publish(2, "live", "bogus").is_err());
        bridge.on_connect(CONN, ip);
        bridge.on_connect(2, ip);
        assert!(
            !bridge.is_auth_rate_limited(&format!("{}:publish", remote_ip_of(ip))),
            "pre-on_connect per-conn buckets must not throttle the shared IP"
        );
    }

    #[test]
    fn auth_rate_limit_survives_reconnect_from_same_ip() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);
        let ip = "203.0.113.7:1935";

        // Exhaust the failure budget across many short-lived connections from
        // the same client IP, each closed after its failed attempt.
        for conn in 0..RTMP_AUTH_MAX_FAILURES as u64 {
            bridge.on_connect(conn, ip);
            assert!(bridge.authorize_publish(conn, "live", "bogus").is_err());
            bridge.on_close(conn);
        }

        // A fresh connection from the same IP must still be throttled — the
        // window must not reset just because each prior connection closed.
        // Assert the throttle directly (not just an Err from a bogus key,
        // which would fail either way) to actually prove rate limiting.
        let next_conn = RTMP_AUTH_MAX_FAILURES as u64;
        bridge.on_connect(next_conn, ip);
        assert!(bridge.is_auth_rate_limited(&format!("{}:publish", remote_ip_of(ip))));
        assert!(
            bridge
                .authorize_publish(next_conn, "live", "bogus")
                .is_err()
        );

        // A different client IP is unaffected.
        let other_ip = "198.51.100.1:1935";
        bridge.on_connect(next_conn + 1, other_ip);
        assert!(!bridge.is_auth_rate_limited(&format!("{}:publish", remote_ip_of(other_ip))));
        assert!(
            bridge
                .authorize_publish(next_conn + 1, "live", "bogus")
                .is_err()
        );
    }

    #[test]
    fn successful_publish_does_not_clear_play_failures_from_same_ip() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(db);
        let ip = "203.0.113.77:1935";

        for conn in 0..RTMP_AUTH_MAX_FAILURES as u64 {
            bridge.on_connect(conn, ip);
            assert!(bridge.authorize_play(conn, "live", "bogus").is_err());
            bridge.on_close(conn);
        }
        assert!(bridge.is_auth_rate_limited(&format!("{}:play", remote_ip_of(ip))));

        // A successful publish from the same IP must not reset the play window.
        bridge.on_connect(1_000, ip);
        assert!(
            bridge
                .authorize_publish(1_000, "live", &s.publish_key)
                .is_ok()
        );
        assert!(
            bridge.is_auth_rate_limited(&format!("{}:play", remote_ip_of(ip))),
            "a successful publish must not clear play-failure tracking"
        );
        bridge.on_connect(1_001, ip);
        assert!(
            bridge.authorize_play(1_001, "live", "bogus").is_err(),
            "play from a throttled IP must stay rejected despite a successful publish"
        );
    }

    #[test]
    fn mark_closed_records_the_close_once_and_ignores_unknown_conns() {
        let bridge = test_bridge(Arc::new(Db::open(":memory:").unwrap()));
        bridge.mark_closed(99);
        assert!(!bridge.conns.lock().contains_key(&99));

        bridge.on_connect(1, "127.0.0.1:1000");
        bridge.mark_closed(1);
        let first = bridge.conns.lock()[&1].closed_at.expect("close recorded");
        bridge.mark_closed(1);
        assert_eq!(bridge.conns.lock()[&1].closed_at, Some(first));
        bridge.on_close(1);
        assert!(!bridge.conns.lock().contains_key(&1));
    }

    #[test]
    fn publish_and_play_reject_stream_marked_for_deletion() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let deleted = Arc::new(Mutex::new(HashSet::new()));
        deleted.lock().insert("s1".to_string());
        let bridge = DbRtmpBridge::new(db, deleted);

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_err());
        bridge.on_close(1);

        bridge.on_connect(2, "127.0.0.1:1000");
        assert!(bridge.authorize_play(2, "live", &s.play_key).is_err());
    }

    #[test]
    fn recognized_key_rejections_consume_auth_budget() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        assert!(db.stream_disable("s1").unwrap());
        let bridge = test_bridge(db);
        let ip = "203.0.113.8:1935";

        for conn in 0..RTMP_AUTH_MAX_FAILURES as u64 {
            bridge.on_connect(conn, ip);
            assert!(
                bridge
                    .authorize_publish(conn, "live", &s.publish_key)
                    .is_err()
            );
            bridge.on_close(conn);
        }

        assert!(bridge.is_auth_rate_limited(&format!("{}:publish", remote_ip_of(ip))));
    }

    #[test]
    fn recognized_key_and_credential_failures_share_auth_budget() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        assert!(db.stream_disable("s1").unwrap());
        let bridge = test_bridge(db);
        let ip = "203.0.113.55:1935";
        let remote_ip = remote_ip_of(ip);

        bridge.on_connect(1, ip);
        assert!(
            bridge.authorize_publish(1, "live", &s.publish_key).is_err(),
            "valid key on disabled stream must still be rejected"
        );
        bridge.on_close(1);

        for conn in 2..=(RTMP_AUTH_MAX_FAILURES as u64) {
            bridge.on_connect(conn, ip);
            assert!(bridge.authorize_publish(conn, "live", "bogus").is_err());
            bridge.on_close(conn);
        }

        assert!(
            bridge.is_auth_rate_limited(&format!("{remote_ip}:publish")),
            "recognized-key probe followed by bogus guesses must hit the same limit as invalid keys alone"
        );
    }

    #[test]
    fn publish_rejects_unknown_key() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", "bogus").is_err());
    }

    #[test]
    fn publish_rejects_key_for_wrong_app() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(
            bridge
                .authorize_publish(1, "other", &s.publish_key)
                .is_err()
        );
        assert_eq!(db.publisher_list(Some("s1")).len(), 0);
    }

    #[test]
    fn play_rejects_key_for_wrong_app() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "other", &s.play_key).is_err());
        assert_eq!(db.player_list(Some("s1")).len(), 0);
    }

    #[test]
    fn publish_then_close_deactivates_publisher() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        assert_eq!(db.publisher_list(Some("s1")).len(), 1);

        bridge.on_close(1);
        assert_eq!(db.publisher_list(Some("s1")).len(), 0);
    }

    /// A deactivation whose write failed on connection close is retried from
    /// the poll loop: a row that can be written is written and not queued
    /// again, a row that no longer exists is dropped, and a row whose write
    /// keeps failing is queued again.
    #[test]
    fn pending_deactivations_are_written_dropped_and_requeued() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let _s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        // Nothing is pending: the retry does nothing.
        bridge.retry_pending_deactivations();

        assert!(db.publisher_try_acquire(&Publisher {
            id: "pub_ok".to_string(),
            stream_id: "s1".to_string(),
            connected_at: crate::db::now_ts(),
            active: true,
            ..Default::default()
        }));
        {
            let mut pending = bridge.pending_deactivations.lock();
            // The row of a publisher whose connection is gone.
            pending.push(PendingDeactivation::Publisher(Publisher {
                id: "pub_ok".to_string(),
                stream_id: "s1".to_string(),
                connected_at: crate::db::now_ts(),
                active: false,
                ..Default::default()
            }));
            // A row that no longer exists needs no retry.
            pending.push(PendingDeactivation::Player(Player {
                id: "pl_gone".to_string(),
                stream_id: "s1".to_string(),
                connected_at: crate::db::now_ts(),
                active: false,
                ..Default::default()
            }));
        }

        bridge.retry_pending_deactivations();
        assert!(
            bridge.pending_deactivations.lock().is_empty(),
            "a written and a vanished row must not be queued again"
        );
        assert!(
            db.publisher_list(Some("s1")).is_empty(),
            "the retry must write the row with active=0"
        );

        // The retry interval throttles the next cycle: the queued row waits.
        bridge
            .pending_deactivations
            .lock()
            .push(PendingDeactivation::Publisher(Publisher {
                id: "pub_fail".to_string(),
                stream_id: "s1".to_string(),
                connected_at: crate::db::now_ts(),
                active: false,
                ..Default::default()
            }));
        bridge.retry_pending_deactivations();
        assert_eq!(
            bridge.pending_deactivations.lock().len(),
            1,
            "a throttled cycle must not touch the queue"
        );

        // The write fails now, and the read-only existence check fails
        // closed: the row stays queued for a later cycle.
        db.with_conn(|c| c.execute("DROP TABLE publishers", []))
            .unwrap();
        // The retry interval would throttle the next cycle: clear it so the
        // test drives the next cycle right away.
        *bridge.last_deactivation_retry.lock() = None;
        bridge.retry_pending_deactivations();
        assert_eq!(
            bridge.pending_deactivations.lock().len(),
            1,
            "a row whose write failed must be queued again"
        );
    }

    /// One poll cycle retries a bounded number of rows: the rest stay queued
    /// for the next cycle instead of stalling the poll loop.
    #[test]
    fn pending_deactivation_retry_is_bounded_per_cycle() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let _s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        {
            let mut pending = bridge.pending_deactivations.lock();
            for i in 0..=MAX_PENDING_DEACTIVATION_BATCH {
                pending.push(PendingDeactivation::Publisher(Publisher {
                    id: format!("pub_batch{i}"),
                    stream_id: "s1".to_string(),
                    connected_at: crate::db::now_ts(),
                    active: false,
                    ..Default::default()
                }));
            }
        }

        bridge.retry_pending_deactivations();
        assert_eq!(
            bridge.pending_deactivations.lock().len(),
            1,
            "one cycle must retry at most {MAX_PENDING_DEACTIVATION_BATCH} rows"
        );
    }

    /// A deactivation that fails on connection close is queued for the poll
    /// loop: the connection state is gone, so no later lifecycle event would
    /// retry the write.
    #[test]
    fn failed_deactivation_on_close_is_queued_for_the_poll_loop() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());

        // The deactivation write fails on close: the row is queued instead of
        // leaking an `active=1` publisher that blocks every later publish.
        db.with_conn(|c| c.execute("DROP TABLE publishers", []))
            .unwrap();
        bridge.on_close(1);
        assert_eq!(bridge.pending_deactivations.lock().len(), 1);
    }

    #[test]
    fn release_publisher_clears_role_when_the_row_was_cascade_deleted() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());

        // Delete the stream out from under the publisher row (cascades),
        // so the UPDATE in release_publisher affects 0 rows and fails.
        assert!(matches!(db.stream_delete("s1"), Some(true)));

        bridge.release_publisher(1);

        // A vanished row must not pin a phantom role.
        assert!(bridge.conns.lock().get(&1).unwrap().publisher.is_none());
    }

    #[test]
    fn release_publisher_keeps_role_on_transient_db_failure() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        db.with_conn(|c| c.execute("DROP TABLE publishers", []))
            .unwrap();
        bridge.release_publisher(1);
        assert!(bridge.session_rows(1).0.is_some());
    }

    #[test]
    fn release_player_keeps_role_on_transient_db_failure() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s.play_key).is_ok());
        db.with_conn(|c| c.execute("DROP TABLE players", []))
            .unwrap();
        bridge.release_player(1);
        assert!(bridge.session_rows(1).1.is_some());
    }

    #[test]
    fn release_player_clears_role_when_the_row_was_cascade_deleted() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s.play_key).is_ok());
        let viewer_id = bridge.session_rows(1).1.unwrap().viewer_id;
        assert!(matches!(db.stream_delete("s1"), Some(true)));
        assert_eq!(db.player_active_count_for_viewer(&viewer_id), 0);

        bridge.release_player(1);

        assert!(bridge.conns.lock().get(&1).unwrap().player.is_none());
        assert_eq!(db.player_active_count_for_viewer(&viewer_id), 0);
    }

    #[test]
    fn close_only_affects_its_own_connection() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        bridge.on_connect(2, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s1.publish_key).is_ok());
        assert!(bridge.authorize_publish(2, "live", &s2.publish_key).is_ok());

        bridge.on_close(1);
        assert_eq!(db.publisher_list(Some("s1")).len(), 0);
        assert_eq!(db.publisher_list(Some("s2")).len(), 1);
    }

    #[test]
    fn second_publish_with_the_key_takes_the_stream_over() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        // More takeovers than the auth-failure limit: none of them counts.
        for conn in 1..=(RTMP_AUTH_MAX_FAILURES as u64 + 5) {
            bridge.on_connect(conn, "127.0.0.1:1000");
            assert!(
                bridge
                    .authorize_publish(conn, "live", &s.publish_key)
                    .is_ok()
            );
            let active = active_publishers(&db, "s1");
            assert_eq!(active.len(), 1);
            assert_eq!(
                Some(&active[0].id),
                bridge.session_rows(conn).0.map(|p| p.id).as_ref()
            );
            assert!(!bridge.has_publisher(conn - 1));
            assert_eq!(bridge.waits_for_displaced_publisher(conn), conn > 1);
        }
    }

    #[test]
    fn takeover_waits_until_every_replaced_connection_is_gone() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        for conn in 1..=3 {
            bridge.on_connect(conn, "127.0.0.1:1000");
            assert!(
                bridge
                    .authorize_publish(conn, "live", &s.publish_key)
                    .is_ok()
            );
        }
        // Three other shards may hold the route for relayed media.
        bridge.displaced_conn_gone(2, 3);
        assert_eq!(bridge.displaced_conns(), [1]);
        bridge.displaced_route_released(2);
        bridge.displaced_route_released(2);
        assert_eq!(bridge.displaced_publishers.lock().len(), 2);
        bridge.displaced_route_released(2);
        bridge.displaced_route_released(2);
        assert_eq!(bridge.displaced_publishers.lock().len(), 1);
        assert!(bridge.waits_for_displaced_publisher(3));
        // The stream is free, but its route is not: no fast-path publish.
        bridge.on_close(3);
        assert!(
            bridge
                .try_fast_authorize_publish(4, "live", &s.publish_key)
                .is_none()
        );
        bridge.displaced_conn_gone(1, 0);
        assert!(bridge.displaced_conns().is_empty());
        assert!(
            bridge
                .try_fast_authorize_publish(4, "live", &s.publish_key)
                .is_some()
        );
    }

    #[test]
    fn a_publisher_is_not_closed_while_its_session_is_still_being_ended() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        bridge.on_connect(2, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        std::thread::scope(|scope| {
            // The database lock blocks the deactivation.
            let (locked_tx, locked_rx) = std::sync::mpsc::channel();
            let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
            let db = &db;
            scope.spawn(move || {
                db.with_conn(|_| {
                    locked_tx.send(()).unwrap();
                    let _ = done_rx.recv();
                });
            });
            locked_rx.recv().unwrap();
            let takeover = scope.spawn(|| bridge.displace_publisher("s1", 2, "127.0.0.1:1000"));
            while bridge.displaced_publishers.lock().is_empty() {
                std::thread::yield_now();
            }
            assert!(bridge.displaced_conns().is_empty());
            done_tx.send(()).unwrap();
            assert!(takeover.join().unwrap());
        });
        assert_eq!(bridge.displaced_conns(), [1]);
    }

    #[test]
    fn failed_takeover_keeps_the_publisher_and_does_not_count() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        bridge.on_connect(2, "127.0.0.1:1001");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        db.with_conn(|c| {
            c.execute_batch(
                "CREATE TRIGGER no_release BEFORE UPDATE ON publishers \
                 BEGIN SELECT RAISE(ABORT, 'test'); END;",
            )
        })
        .unwrap();
        for _ in 0..RTMP_AUTH_MAX_FAILURES + 1 {
            assert!(bridge.authorize_publish(2, "live", &s.publish_key).is_err());
        }
        assert!(bridge.has_publisher(1));
        assert!(bridge.displaced_conns().is_empty());
        assert!(!bridge.is_auth_rate_limited("127.0.0.1:publish"));
    }

    #[test]
    fn orphaned_publisher_deactivation_is_retried_after_a_failed_write() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        let row = bridge.session_rows(1).0.unwrap();
        db.with_conn(|c| {
            c.execute_batch(
                "CREATE TRIGGER no_release BEFORE UPDATE ON publishers \
                 BEGIN SELECT RAISE(ABORT, 'test'); END;",
            )
        })
        .unwrap();
        bridge.deactivate_orphaned_publisher(row);
        assert_eq!(active_publishers(&db, "s1").len(), 1);
        db.with_conn(|c| c.execute_batch("DROP TRIGGER no_release"))
            .unwrap();
        bridge.retry_pending_deactivations();
        assert!(active_publishers(&db, "s1").is_empty());
    }

    #[test]
    fn on_connect_preserves_prior_authorize_publish_state() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        // publish callback can run during poll() before the poll-loop on_connect.
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        bridge.on_connect(1, "127.0.0.1:1000");

        assert!(bridge.has_publisher(1));
        assert_eq!(db.publisher_list(Some("s1")).len(), 1);
    }

    #[test]
    fn is_registered_reflects_on_connect_state() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(db);

        assert!(!bridge.is_registered(7));
        bridge.on_connect(7, "127.0.0.1:1000");
        assert!(bridge.is_registered(7));
    }

    #[test]
    fn authorize_publish_switching_streams_deactivates_prior_publisher() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s1.publish_key).is_ok());
        assert!(bridge.authorize_publish(1, "live", &s2.publish_key).is_ok());

        assert_eq!(db.publisher_list(Some("s1")).len(), 0);
        assert_eq!(db.publisher_list(Some("s2")).len(), 1);
    }

    #[test]
    fn authorize_publish_failed_switch_keeps_prior_publisher_active() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s1.publish_key).is_ok());
        // A publisher of s2 that no connection here holds cannot be replaced.
        let mut other = active_publishers(&db, "s1").remove(0);
        other.id = "other".to_string();
        other.stream_id = "s2".to_string();
        assert!(db.publisher_try_acquire(&other));

        assert!(
            bridge
                .authorize_publish(1, "live", &s2.publish_key)
                .is_err()
        );

        assert!(bridge.has_publisher(1));
        assert_eq!(db.publisher_list(Some("s1")).len(), 1);
        assert_eq!(db.publisher_list(Some("s2")).len(), 1);
    }

    #[test]
    fn on_play_switching_streams_deactivates_prior_player() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s1.play_key).is_ok());
        assert!(bridge.authorize_play(1, "live", &s2.play_key).is_ok());

        assert_eq!(db.player_list(Some("s1")).len(), 0);
        assert_eq!(db.player_list(Some("s2")).len(), 1);

        let guard = bridge.conns.lock();
        assert_eq!(guard.get(&1).unwrap().stream_id.as_str(), "s2");
    }

    #[test]
    fn player_replacement_stats_reset_is_not_consumed_by_publisher_stats() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s1.publish_key).is_ok());
        assert!(bridge.authorize_play(1, "live", &s1.play_key).is_ok());
        bridge.update_publisher_stats(1, 1_000, "avc1", "mp4a", PublisherStreamMetadata::default());
        bridge.update_player_stats(1, 2_000);

        assert!(bridge.authorize_play(1, "live", &s2.play_key).is_ok());
        bridge.update_publisher_stats(1, 1_500, "avc1", "mp4a", PublisherStreamMetadata::default());

        {
            let guard = bridge.conns.lock();
            let cs = guard.get(&1).unwrap();
            assert!(!cs.publisher_stats_reset_pending);
            assert!(cs.player_stats_reset_pending);
        }

        bridge.update_player_stats(1, 2_500);
        db.flush_pending_stats();
        let players = db.player_list(Some("s2"));
        assert_eq!(players.len(), 1);
        assert_eq!(players[0].bytes_out, 0);
    }

    #[test]
    fn update_player_stats_persists_bytes_out() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s.play_key).is_ok());
        bridge.update_player_stats(1, 4096);
        // Queued off the poll thread; persisted by the next flush.
        assert_eq!(db.player_list(Some("s1"))[0].bytes_out, 0);
        db.flush_pending_stats();

        let players = db.player_list(Some("s1"));
        assert_eq!(players.len(), 1);
        assert_eq!(players[0].bytes_out, 4096);
    }

    /// A caller that throttles `update_player_stats` relies on the generation
    /// changing whenever a rebase is armed: releasing a player does.
    #[test]
    fn player_stats_generation_changes_when_a_rebase_is_armed() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s.play_key).is_ok());
        bridge.update_player_stats(1, 1000);
        let before = bridge.player_stats_generation();
        // No rebase armed: the value is stable across stats calls.
        bridge.update_player_stats(1, 2000);
        assert_eq!(bridge.player_stats_generation(), before);
        bridge.release_player(1);
        assert_ne!(bridge.player_stats_generation(), before);
    }

    #[test]
    fn live_conn_count_includes_player_on_different_stream_than_publisher() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s1.publish_key).is_ok());
        assert!(bridge.authorize_play(1, "live", &s2.play_key).is_ok());

        assert_eq!(bridge.live_conn_count_for_stream("s1"), 1);
        assert_eq!(bridge.live_conn_count_for_stream("s2"), 1);
        assert_eq!(bridge.stream_id_for_conn(1), "s1");
        assert_eq!(
            bridge.stream_ids_for_conn(1),
            vec!["s1".to_string(), "s2".to_string()]
        );
    }

    #[test]
    fn play_rejects_when_connection_cap_reached() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        for conn in 1..=crate::db::MAX_CONNECTIONS_PER_PLAY_KEY as u64 {
            bridge.on_connect(conn, "127.0.0.1:1000");
            assert!(bridge.authorize_play(conn, "live", &s.play_key).is_ok());
        }

        bridge.on_connect(99, "127.0.0.1:1000");
        assert!(bridge.authorize_play(99, "live", &s.play_key).is_err());
        assert_eq!(
            db.player_list(Some(&viewer.stream_id))
                .iter()
                .filter(|p| p.viewer_id == viewer.id && p.active)
                .count(),
            crate::db::MAX_CONNECTIONS_PER_PLAY_KEY
        );
    }

    fn active_players(db: &Db, stream_id: &str) -> Vec<Player> {
        db.player_list(Some(stream_id))
            .into_iter()
            .filter(|p| p.active)
            .collect()
    }

    #[test]
    fn fast_play_needs_a_fresh_key_snapshot() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");

        assert!(
            bridge
                .try_fast_authorize_play(1, "live", &s.play_key)
                .is_none()
        );
        db.refresh_key_cache();
        let row = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("cached key admits the play");
        assert_eq!(row.stream_id, "s1");
        assert_eq!(bridge.session_rows(1).1.map(|p| p.id), Some(row.id.clone()));
        assert!(active_players(&db, "s1").is_empty());

        bridge.persist_fast_play(1, &row);
        let rows = active_players(&db, "s1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, row.id);

        bridge.on_close(1);
        assert!(active_players(&db, "s1").is_empty());
        assert_eq!(db.player_active_count_for_viewer(&row.viewer_id), 0);
    }

    #[test]
    fn fast_play_falls_back_after_stream_or_viewer_changes() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        assert!(db.cached_play_key(&s.play_key).is_some());

        assert!(db.stream_set_enabled("s1", false));
        assert!(db.cached_play_key(&s.play_key).is_none());
        assert!(
            bridge
                .try_fast_authorize_play(1, "live", &s.play_key)
                .is_none()
        );
        db.refresh_key_cache();
        // A disabled stream is still cached, but never admitted here: the
        // worker owns every rejection.
        assert!(
            bridge
                .try_fast_authorize_play(1, "live", &s.play_key)
                .is_none()
        );
        assert!(
            bridge
                .try_fast_authorize_play(1, "other", &s.play_key)
                .is_none()
        );
        assert!(bridge.session_rows(1).1.is_none());
    }

    #[test]
    fn fast_play_reservations_count_against_the_per_key_cap() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        let max = crate::db::MAX_CONNECTIONS_PER_PLAY_KEY as u64;
        let mut rows = Vec::new();
        for conn in 0..max {
            rows.push(
                bridge
                    .try_fast_authorize_play(conn, "live", &s.play_key)
                    .expect("slot free"),
            );
        }
        // Unpersisted reservations still hold their slots, on both paths.
        assert!(
            bridge
                .try_fast_authorize_play(max, "live", &s.play_key)
                .is_none()
        );
        assert!(bridge.authorize_play(max, "live", &s.play_key).is_err());

        bridge.cancel_fast_play(0, &rows[0]);
        assert!(bridge.session_rows(0).1.is_none());
        assert!(
            bridge.viewer_id_for_conn(0).is_empty(),
            "cancel_fast_play must drop orphan viewer_id"
        );
        assert!(bridge.authorize_play(max, "live", &s.play_key).is_ok());
        for (conn, row) in rows.iter().enumerate().skip(1) {
            bridge.persist_fast_play(conn as ConnId, row);
        }
        assert_eq!(active_players(&db, "s1").len() as u64, max);
        assert_eq!(db.player_active_count_for_viewer(&rows[0].viewer_id), max);
    }

    #[test]
    fn fast_play_dropped_before_its_write_leaves_no_active_row() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        let row = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("admitted");
        bridge.abandon_roles_for_stream("s1");
        bridge.persist_fast_play(1, &row);
        assert!(active_players(&db, "s1").is_empty());
        assert_eq!(db.player_active_count_for_viewer(&row.viewer_id), 0);
    }

    /// Free loopback port for a test cluster's control/media listener.
    #[cfg(feature = "cluster")]
    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// Start a single-node cluster manager on `db` and return it.
    #[cfg(feature = "cluster")]
    async fn start_test_cluster(db: Arc<Db>) -> Arc<crate::cluster::ClusterManager> {
        let config = crate::cluster::ClusterConfig {
            enabled: true,
            node_id: 1,
            bind: format!("127.0.0.1:{}", free_port()),
            media_bind: format!("127.0.0.1:{}", free_port()),
            bootstrap: true,
            secret: "test-cluster-secret-0123456789abcd".to_string(),
            heartbeat: Duration::from_millis(100),
            allow_loopback_peer_addrs: true,
            ..Default::default()
        };
        crate::cluster::ClusterManager::start(config, db, tokio::runtime::Handle::current())
            .await
            .expect("start cluster manager")
    }

    #[cfg(feature = "cluster")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abandon_roles_issues_one_remote_unsubscribe_per_abandoned_play() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = Arc::new(Db::open(dir.path().join("bridge.db").to_str().unwrap()).unwrap());
        let owned = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        // A second stream with no cluster owner: abandoning its play roles must
        // not be counted as remote unsubscribes — there is nobody to notify.
        let standalone = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        // The owner of s1 is a peer node, so each local play role holds one ref
        // on this node's remote subscription to it.
        db.stream_owner_acquire("s1", 2, 1, crate::db::now_ts())
            .expect("owner row");

        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        for conn in [1, 2] {
            bridge
                .try_fast_authorize_play(conn, "live", &owned.play_key)
                .expect("player admitted");
        }
        for conn in [3, 4] {
            bridge
                .try_fast_authorize_play(conn, "live", &standalone.play_key)
                .expect("player admitted");
        }

        bridge.abandon_roles_for_stream("s2");
        assert_eq!(
            bridge
                .remote_play_unsubscribes
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "without a cluster coordinator nothing was notified, so nothing may \
             have been counted"
        );

        let mgr = start_test_cluster(Arc::clone(&db)).await;
        bridge.set_coordinator(Arc::new(StateCoordinator::cluster(Arc::clone(&mgr))));

        // One remote subscription ref per local play role, keyed by the player
        // session id the bridge releases on teardown (an unlearned address
        // keeps the ref without dialing).
        for conn in [1, 2] {
            let player = bridge.session_rows(conn).1.expect("admitted play role");
            mgr.media()
                .subscribe_remote("", 2, "live", "s1", 1, &player.id)
                .await;
        }
        assert_eq!(mgr.media().subscribed_nodes_for("live", "s1"), vec![2]);

        bridge.abandon_roles_for_stream("s1");

        assert_eq!(
            bridge
                .remote_play_unsubscribes
                .load(std::sync::atomic::Ordering::Relaxed),
            2,
            "each abandoned play role issues one remote-play unsubscribe to the \
             coordinator"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !mgr.media().subscribed_nodes_for("live", "s1").is_empty() {
            assert!(
                Instant::now() < deadline,
                "each abandoned play role holds its own subscription ref and must \
                 release it, or the owner keeps forwarding with no local viewer"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn fast_play_whose_write_fails_is_disconnected() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        let mut row = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("admitted");
        // Unwritable row: bytes_out doesn't fit the column.
        row.bytes_out = u64::MAX;
        bridge.persist_fast_play(1, &row);
        assert!(bridge.take_pending_force_close(1));
        assert!(bridge.session_rows(1).1.is_none());
        assert_eq!(db.player_active_count_for_viewer(&row.viewer_id), 0);
    }

    fn active_publishers(db: &Db, stream_id: &str) -> Vec<Publisher> {
        db.publisher_list(Some(stream_id))
            .into_iter()
            .filter(|p| p.active)
            .collect()
    }

    #[test]
    fn fast_publish_admits_one_publisher_per_stream() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        assert!(
            bridge
                .try_fast_authorize_publish(1, "live", &s.publish_key)
                .is_none()
        );
        db.refresh_key_cache();
        assert!(
            bridge
                .try_fast_authorize_publish(1, "other", &s.publish_key)
                .is_none()
        );
        let row = bridge
            .try_fast_authorize_publish(1, "live", &s.publish_key)
            .expect("cached key admits the publish");
        assert_eq!(bridge.stream_id_for_conn(1), "s1");
        // A second publisher for the same stream goes to the worker, which
        // lets it take the stream over.
        assert!(
            bridge
                .try_fast_authorize_publish(2, "live", &s.publish_key)
                .is_none()
        );
        bridge.persist_fast_publish(1, &row);
        assert_eq!(active_publishers(&db, "s1").len(), 1);

        bridge.on_close(1);
        assert!(active_publishers(&db, "s1").is_empty());
        assert!(
            bridge
                .try_fast_authorize_publish(2, "live", &s.publish_key)
                .is_some()
        );
    }

    #[test]
    fn fast_publish_that_loses_the_race_is_disconnected() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        let row = bridge
            .try_fast_authorize_publish(1, "live", &s.publish_key)
            .expect("admitted");
        // Another publisher's row lands first (a publish the worker was
        // already handling when this one was admitted).
        let other = Publisher {
            id: "other".into(),
            stream_id: "s1".into(),
            active: true,
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&other));
        bridge.persist_fast_publish(1, &row);
        assert!(bridge.take_pending_force_close(1));
        assert!(bridge.stream_id_for_conn(1).is_empty());
        let rows = active_publishers(&db, "s1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "other");
    }

    #[test]
    fn fast_publish_dropped_before_its_write_leaves_no_active_row() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        let row = bridge
            .try_fast_authorize_publish(1, "live", &s.publish_key)
            .expect("admitted");
        bridge.abandon_roles_for_stream("s1");
        bridge.persist_fast_publish(1, &row);
        assert!(active_publishers(&db, "s1").is_empty());
    }

    #[test]
    fn fast_publish_is_skipped_for_a_disabled_stream() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        assert!(db.cached_publish_key(&s.publish_key).is_some());
        assert!(db.stream_set_enabled("s1", false));
        assert!(db.cached_publish_key(&s.publish_key).is_none());
        db.refresh_key_cache();
        assert!(db.cached_publish_key(&s.publish_key).is_none());
        assert!(
            bridge
                .try_fast_authorize_publish(1, "live", &s.publish_key)
                .is_none()
        );
    }

    #[test]
    fn resolve_media_output_stream_id_prefers_route_as_stream_id() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let a = add_stream_with_player(&db, "stream_a", "pub_a", "play_a");
        let b = add_stream_with_player(&db, "stream_b", "pub_b", "play_b");
        let bridge = test_bridge(Arc::clone(&db));

        assert_eq!(
            bridge.resolve_media_output_stream_id(1, "stream_b"),
            "stream_b",
            "frame_route matching a stream id must win before conn/publish_key"
        );

        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &a.publish_key).is_ok());
        assert_eq!(
            bridge.resolve_media_output_stream_id(1, "not_a_stream_id"),
            "stream_a",
            "unknown route falls back to the conn's authorized stream"
        );

        assert_eq!(
            bridge.resolve_media_output_stream_id(99, &b.publish_key),
            "stream_b",
            "no conn mapping falls back to publish_key lookup"
        );
        assert_eq!(
            bridge.resolve_media_output_stream_id(99, "orphan_route"),
            "orphan_route",
            "final fallback keeps the frame route string"
        );
    }

    #[test]
    fn resolve_media_output_stream_id_id_beats_foreign_publish_key() {
        // stream_b.id == stream_a's publish_key: media-output must attribute
        // to B (id lookup) and never steal via publish_key → A.
        let db = Arc::new(Db::open(":memory:").unwrap());
        let shared = crate::keygen::test_pad_access_key("shared_id_and_pub_key_xxxxxxxxxx");
        let stream_a = crate::db::Stream {
            id: "stream_a".to_string(),
            name: "A".to_string(),
            app: "live".to_string(),
            publish_key: shared.clone(),
            play_key: crate::keygen::test_pad_access_key("play_a_key_xxxxxxxxxxxxxxxxxx"),
            stats_key: crate::keygen::test_pad_access_key("stats_a_key_xxxxxxxxxxxxxxxxx"),
            enabled: true,
            created_at: crate::db::now_ts(),
        };
        let stream_b = crate::db::Stream {
            id: shared.clone(),
            name: "B".to_string(),
            app: "live".to_string(),
            publish_key: crate::keygen::test_pad_access_key("pub_b_key_xxxxxxxxxxxxxxxxxxx"),
            play_key: crate::keygen::test_pad_access_key("play_b_key_xxxxxxxxxxxxxxxxxx"),
            stats_key: crate::keygen::test_pad_access_key("stats_b_key_xxxxxxxxxxxxxxxxx"),
            enabled: true,
            created_at: crate::db::now_ts(),
        };
        db.stream_add(&stream_a).unwrap();
        db.stream_add(&stream_b).unwrap();
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &shared).is_ok());
        assert_eq!(bridge.stream_id_for_conn(1), "stream_a");
        assert_eq!(
            bridge.resolve_media_output_stream_id(1, &shared),
            shared,
            "id-shaped route must not be re-resolved as another stream's publish_key"
        );
    }

    #[test]
    fn cancel_fast_play_keeps_publisher_stream_id() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        let play = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted alongside publisher");
        bridge.cancel_fast_play(1, &play);
        assert!(bridge.session_rows(1).1.is_none());
        assert!(bridge.viewer_id_for_conn(1).is_empty());
        assert_eq!(
            bridge.stream_id_for_conn(1),
            "s1",
            "surviving publisher must keep stream_id after play cancel"
        );
    }

    #[test]
    fn failed_persist_fast_play_deactivation_is_queued_for_retry() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        let play = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        // Drop the role before the queued persist runs, so persist inserts
        // the row and then tries to deactivate it.
        bridge.release_player(1);
        db.with_conn(|c| {
            c.execute_batch("CREATE TRIGGER block_player_update BEFORE UPDATE ON players BEGIN SELECT RAISE(FAIL, 'injected'); END;").unwrap()
        });
        bridge.persist_fast_play(1, &play);
        assert_eq!(bridge.pending_deactivations.lock().len(), 1);
        assert!(
            db.player_list(Some("s1"))
                .iter()
                .any(|row| row.id == play.id && row.active)
        );
    }

    #[test]
    fn failed_persist_fast_publish_deactivation_is_queued_for_retry() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        let publish = bridge.session_rows(1).0.expect("publisher admitted");
        bridge.release_publisher(1);
        db.with_conn(|c| {
            c.execute("DELETE FROM publishers WHERE id=?1", [&publish.id])
                .unwrap()
        });
        db.with_conn(|c| {
            c.execute_batch("CREATE TRIGGER block_publisher_update BEFORE UPDATE ON publishers BEGIN SELECT RAISE(FAIL, 'injected'); END;").unwrap()
        });
        bridge.persist_fast_publish(1, &publish);
        assert_eq!(bridge.pending_deactivations.lock().len(), 1);
        assert!(
            db.publisher_list(Some("s1"))
                .iter()
                .any(|r| r.id == publish.id && r.active)
        );
    }

    #[test]
    fn release_before_fast_play_persist_settles_the_slot_once() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        let play = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        assert_eq!(db.player_active_count_for_viewer(&play.viewer_id), 1);
        // The queued write, not this release, settles the reservation.
        bridge.release_player(1);
        assert!(bridge.session_rows(1).1.is_none());
        assert_eq!(db.player_active_count_for_viewer(&play.viewer_id), 1);
        bridge.persist_fast_play(1, &play);
        assert_eq!(db.player_active_count_for_viewer(&play.viewer_id), 0);
        assert!(
            db.player_list(Some("s1"))
                .iter()
                .all(|player| !player.active)
        );
    }

    #[test]
    fn cancel_fast_publish_keeps_player_stream_id() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        let play = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        let publish = bridge
            .try_fast_authorize_publish(1, "live", &s.publish_key)
            .expect("publish admitted alongside play");

        bridge.cancel_fast_publish(1, &publish);

        assert!(
            bridge.session_rows(1).0.is_none(),
            "the cancelled publisher must be dropped"
        );
        assert_eq!(
            bridge.session_rows(1).1.map(|p| p.id),
            Some(play.id),
            "the player must survive the publisher cancel"
        );
        assert_eq!(
            bridge.stream_id_for_conn(1),
            "s1",
            "surviving player must keep stream_id after publish cancel"
        );
    }

    #[test]
    fn release_publisher_if_id_clears_only_the_named_session() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");

        bridge.release_publisher_if_id(1, "missing");
        bridge.release_publisher_if_id(99, "missing");

        let play = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        assert!(db.player_try_acquire(&play));
        let publish = bridge
            .try_fast_authorize_publish(1, "live", &s.publish_key)
            .expect("publish admitted");
        assert!(db.publisher_try_acquire(&publish));
        bridge.ownership_epochs.lock().insert(1, ("s1".into(), 1));

        bridge.release_publisher_if_id(1, "other-session");
        assert_eq!(
            bridge.session_rows(1).0.as_ref().map(|row| row.id.as_str()),
            Some(publish.id.as_str())
        );

        bridge.release_publisher_if_id(1, &publish.id);
        assert!(bridge.session_rows(1).0.is_none());
        assert_eq!(
            bridge.session_rows(1).1.as_ref().map(|row| row.id.as_str()),
            Some(play.id.as_str())
        );
        assert_eq!(bridge.stream_id_for_conn(1), "s1");
        assert!(db.publisher_list(Some("s1")).is_empty());

        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        db.refresh_key_cache();
        bridge.on_connect(2, "127.0.0.1:1001");
        let only_publish = bridge
            .try_fast_authorize_publish(2, "live", &s2.publish_key)
            .expect("publish admitted");
        assert!(db.publisher_try_acquire(&only_publish));
        bridge.release_publisher_if_id(2, &only_publish.id);
        assert!(bridge.stream_id_for_conn(2).is_empty());
    }

    #[test]
    fn release_publisher_if_id_keeps_the_role_on_transient_db_failure() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        let publisher_id = bridge.session_rows(1).0.unwrap().id;
        db.with_conn(|c| c.execute("DROP TABLE publishers", []))
            .unwrap();
        bridge.release_publisher_if_id(1, &publisher_id);
        assert_eq!(
            bridge.session_rows(1).0.as_ref().map(|p| p.id.as_str()),
            Some(publisher_id.as_str())
        );
    }

    #[test]
    fn release_publisher_if_id_clears_the_role_when_the_row_was_cascade_deleted() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_publish(1, "live", &s.publish_key).is_ok());
        let publisher_id = bridge.session_rows(1).0.unwrap().id;
        assert!(matches!(db.stream_delete("s1"), Some(true)));
        bridge.release_publisher_if_id(1, &publisher_id);
        assert!(bridge.session_rows(1).0.is_none());
    }

    #[test]
    fn release_publisher_keeps_ownership_acquired_for_a_newer_stream() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s1 = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let _s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.set_coordinator(Arc::new(StateCoordinator::standalone(Arc::clone(&db))));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");

        let publish_a = bridge
            .try_fast_authorize_publish(1, "live", &s1.publish_key)
            .expect("publish admitted");
        assert!(db.publisher_try_acquire(&publish_a));
        assert_eq!(
            bridge.ownership_epochs.lock().get(&1).cloned(),
            Some(("s1".to_string(), 1))
        );

        // A same-connection switch to s2 is in flight: the auth worker has
        // already acquired s2's ownership and recorded it, but has not swapped
        // `ConnState.publisher` yet. Releasing the s1 row must leave it alone.
        bridge
            .ownership_epochs
            .lock()
            .insert(1, ("s2".to_string(), 7));

        bridge.release_publisher(1);

        assert_eq!(
            bridge.ownership_epochs.lock().get(&1).cloned(),
            Some(("s2".to_string(), 7))
        );
        assert_eq!(bridge.ownership_epoch_for_conn(1), Some(7));
        assert!(bridge.session_rows(1).0.is_none());
    }

    #[test]
    fn ownership_release_does_not_take_a_newer_stream_entry() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let bridge = test_bridge(Arc::clone(&db));
        bridge.set_coordinator(Arc::new(StateCoordinator::standalone(Arc::clone(&db))));

        // The publisher role still names s1, but a same-connection republish
        // has already installed s2's ownership entry by the time the release
        // takes the map lock. The guarded release must leave s2 alone.
        bridge
            .ownership_epochs
            .lock()
            .insert(1, ("s2".to_string(), 7));
        bridge.try_release_ownership_for_conn_if_stream(1, "s1");
        assert_eq!(
            bridge.ownership_epochs.lock().get(&1).cloned(),
            Some(("s2".to_string(), 7))
        );

        // A retagged newer epoch for the same stream is still this
        // connection's ownership and is released.
        bridge
            .ownership_epochs
            .lock()
            .insert(1, ("s1".to_string(), 9));
        bridge.try_release_ownership_for_conn_if_stream(1, "s1");
        assert!(bridge.ownership_epochs.lock().get(&1).is_none());
    }

    #[test]
    fn release_player_if_id_clears_only_the_named_session() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");

        bridge.release_player_if_id(1, "missing");
        bridge.release_player_if_id(99, "missing");

        let publish = bridge
            .try_fast_authorize_publish(1, "live", &s.publish_key)
            .expect("publish admitted");
        assert!(db.publisher_try_acquire(&publish));
        let play = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        assert!(db.player_try_acquire(&play));

        bridge.release_player_if_id(1, "other-session");
        assert_eq!(
            bridge.session_rows(1).1.as_ref().map(|row| row.id.as_str()),
            Some(play.id.as_str())
        );

        bridge.release_player_if_id(1, &play.id);
        assert!(bridge.session_rows(1).1.is_none());
        assert!(bridge.viewer_id_for_conn(1).is_empty());
        assert_eq!(
            bridge.session_rows(1).0.as_ref().map(|row| row.id.as_str()),
            Some(publish.id.as_str())
        );
        assert_eq!(bridge.stream_id_for_conn(1), "s1");
        assert!(db.player_list(Some("s1")).is_empty());

        let s2 = add_stream_with_player(&db, "s2", "pub_k2", "pl_k2");
        db.refresh_key_cache();
        bridge.on_connect(2, "127.0.0.1:1001");
        let only_play = bridge
            .try_fast_authorize_play(2, "live", &s2.play_key)
            .expect("play admitted");
        assert!(db.player_try_acquire(&only_play));
        bridge.release_player_if_id(2, &only_play.id);
        assert!(bridge.stream_id_for_conn(2).is_empty());
    }

    #[test]
    fn release_player_if_id_keeps_the_role_on_transient_db_failure() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s.play_key).is_ok());
        let player_id = bridge.session_rows(1).1.unwrap().id;
        db.with_conn(|c| c.execute("DROP TABLE players", []))
            .unwrap();

        bridge.release_player_if_id(1, &player_id);

        assert_eq!(
            bridge.session_rows(1).1.as_ref().map(|p| p.id.as_str()),
            Some(player_id.as_str())
        );
    }

    #[test]
    fn release_player_if_id_clears_the_role_when_the_row_was_cascade_deleted() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k", "pl_k");
        let bridge = test_bridge(Arc::clone(&db));
        bridge.on_connect(1, "127.0.0.1:1000");
        assert!(bridge.authorize_play(1, "live", &s.play_key).is_ok());
        let player_id = bridge.session_rows(1).1.unwrap().id;
        assert!(matches!(db.stream_delete("s1"), Some(true)));

        bridge.release_player_if_id(1, &player_id);
        assert!(bridge.session_rows(1).1.is_none());
    }

    #[cfg(feature = "cluster")]
    #[test]
    fn release_player_if_id_retires_a_row_persisted_during_the_release() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        let player = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        let persisted = player.clone();
        *bridge.player_release_after_update_hook.lock() =
            Some(Box::new(move |bridge: &DbRtmpBridge, conn: ConnId| {
                bridge.persist_fast_play(conn, &persisted);
            }));

        bridge.release_player_if_id(1, &player.id);

        assert!(bridge.session_rows(1).1.is_none());
        assert_eq!(db.player_active_count_for_viewer(&player.viewer_id), 0);
        assert!(db.player_list(Some("s1")).iter().all(|row| !row.active));
    }

    #[cfg(feature = "cluster")]
    #[test]
    fn failed_retirement_of_a_concurrently_persisted_player_is_queued() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        let player = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        let persisted = player.clone();
        *bridge.player_release_after_update_hook.lock() =
            Some(Box::new(move |bridge: &DbRtmpBridge, conn: ConnId| {
                bridge.persist_fast_play(conn, &persisted);
            }));
        db.with_conn(|c| {
            c.execute_batch("CREATE TRIGGER block_player_update BEFORE UPDATE ON players BEGIN SELECT RAISE(FAIL, 'injected'); END;").unwrap()
        });
        bridge.release_player_if_id(1, &player.id);
        assert_eq!(bridge.pending_deactivations.lock().len(), 1);
        assert!(
            db.player_list(Some("s1"))
                .iter()
                .any(|row| row.id == player.id && row.active)
        );
    }

    #[cfg(feature = "cluster")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn release_player_if_id_does_not_unsubscribe_a_superseded_session() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = Arc::new(Db::open(dir.path().join("bridge.db").to_str().unwrap()).unwrap());
        let s = add_stream_with_player(&db, "s1", "pub_k1", "pl_k1");
        let bridge = test_bridge(Arc::clone(&db));
        db.refresh_key_cache();
        bridge.on_connect(1, "127.0.0.1:1000");
        // Admit before the coordinator exists, then persist the row, so the
        // play role holds exactly one remote subscription ref.
        let player = bridge
            .try_fast_authorize_play(1, "live", &s.play_key)
            .expect("play admitted");
        bridge.persist_fast_play(1, &player);

        let mgr = start_test_cluster(Arc::clone(&db)).await;
        bridge.set_coordinator(Arc::new(StateCoordinator::cluster(Arc::clone(&mgr))));
        mgr.media()
            .subscribe_remote("", 2, "live", "s1", 1, "viewer")
            .await;

        // A same-stream replay replaces the session while the release of the
        // old one sits between its DB write and its still-current check.
        let replacement_id = "replacement-player-session".to_string();
        let replacement_stream = s.id.clone();
        let replacement_viewer = player.viewer_id.clone();
        *bridge.player_release_after_update_hook.lock() =
            Some(Box::new(move |bridge: &DbRtmpBridge, conn: ConnId| {
                let mut guard = bridge.conns.lock();
                if let Some(cs) = guard.get_mut(&conn) {
                    cs.player = Some(Player {
                        id: replacement_id.clone(),
                        stream_id: replacement_stream.clone(),
                        viewer_id: replacement_viewer.clone(),
                        app: "live".to_string(),
                        active: true,
                        ..Default::default()
                    });
                }
            }));

        bridge.release_player_if_id(1, &player.id);

        assert_eq!(
            bridge
                .remote_play_unsubscribes
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "a release that lost its session to a replacement must not drop the \
             replacement's remote-play subscription"
        );
        assert_eq!(
            bridge.session_rows(1).1.map(|row| row.id),
            Some("replacement-player-session".to_string()),
            "the replacement session must stay installed"
        );
        assert_eq!(
            mgr.media().subscribed_nodes_for("live", "s1").len(),
            1,
            "the remote subscription ref is owned by the replacement session"
        );
    }
}
