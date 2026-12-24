//! SQLite persistence layer.
//!
//! Stores streams, publishers, players and stats samples. `Db` wraps a
//! single connection behind a mutex; SQLite itself only allows one writer
//! at a time anyway, so this matches the C version's locking model without
//! needing a connection pool.

use parking_lot::{Mutex, ReentrantMutex};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Open flags for on-disk databases. `SQLITE_OPEN_NOFOLLOW` blocks a local
/// attacker from planting a symlink at `LRTMP2_DB` to hijack or replace the
/// credential store before startup.
fn on_disk_db_open_flags() -> OpenFlags {
    OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX
        | OpenFlags::SQLITE_OPEN_NOFOLLOW
}

/// Read-only connections for [`Db::read`]. A WAL reader sees the last committed
/// state and neither waits for the writer nor blocks it, so statistics requests
/// stay off the connection that publish/play authorization needs.
///
/// A connection is taken for one synchronous read and put back, so there are
/// never more of them than threads reading at the same time.
struct Readers {
    /// The path [`Db::open`] was called with; `None` for a database without a
    /// file, which other connections cannot open.
    path: Option<String>,
    idle: Mutex<Vec<Connection>>,
}

impl Readers {
    fn connect(path: &str) -> rusqlite::Result<Connection> {
        let flags = on_disk_db_open_flags() - OpenFlags::SQLITE_OPEN_CREATE;
        let conn = Connection::open_with_flags(path, flags)?;
        conn.busy_timeout(std::time::Duration::from_millis(1000))?;
        // The queries touch a handful of pages, so the default 2 MiB page cache
        // per connection would only cost memory.
        conn.execute_batch("PRAGMA query_only=ON; PRAGMA cache_size=-256;")?;
        Ok(conn)
    }

    /// Runs `f` in one read transaction. `None` when there is no file to open
    /// or the read failed; "no rows" is an answer, not a failure.
    fn read<R>(
        &self,
        f: impl Fn(&Connection) -> rusqlite::Result<R>,
    ) -> Option<rusqlite::Result<R>> {
        let path = self.path.as_deref()?;
        let idle = self.idle.lock().pop();
        let result = idle
            .map_or_else(|| Self::connect(path), Ok)
            .and_then(|conn| {
                let result = conn.unchecked_transaction().and_then(|tx| f(&tx));
                if let Err(e) = &result
                    && *e != rusqlite::Error::QueryReturnedNoRows
                {
                    return result.map(Ok);
                }
                self.idle.lock().push(conn);
                Ok(result)
            });
        result
            .inspect_err(|e| {
                crate::log_debug!("read-only query failed, using the main connection: {e}");
            })
            .ok()
    }
}

/// A transaction on the shared connection -- or, when a [`Db::batch`]
/// transaction is already open on it, a savepoint nested inside that one,
/// so the operation can still be rolled back on its own without aborting
/// the rest of the batch. Rolls back on drop unless committed. Derefs to the
/// connection for running statements.
pub(crate) struct DbTx<'c> {
    conn: &'c Connection,
    savepoint: bool,
    finished: bool,
}

impl<'c> DbTx<'c> {
    pub(crate) fn begin(conn: &'c Connection) -> rusqlite::Result<Self> {
        let savepoint = !conn.is_autocommit();
        conn.execute_batch(if savepoint {
            "SAVEPOINT db_tx"
        } else {
            "BEGIN DEFERRED"
        })?;
        Ok(Self {
            conn,
            savepoint,
            finished: false,
        })
    }

    /// On failure the transaction (or savepoint) is still rolled back when
    /// `self` drops, so a failed `COMMIT`/`RELEASE` can't leave the shared
    /// connection inside an abandoned transaction, and a failed operation
    /// inside a batch can't be persisted by the batch's outer commit.
    pub(crate) fn commit(mut self) -> rusqlite::Result<()> {
        self.conn.execute_batch(if self.savepoint {
            "RELEASE db_tx"
        } else {
            "COMMIT"
        })?;
        self.finished = true;
        Ok(())
    }

    pub(crate) fn rollback(mut self) -> rusqlite::Result<()> {
        self.finished = true;
        self.conn.execute_batch(Self::rollback_sql(self.savepoint))
    }

    fn rollback_sql(savepoint: bool) -> &'static str {
        if savepoint {
            "ROLLBACK TO db_tx; RELEASE db_tx"
        } else {
            "ROLLBACK"
        }
    }
}

impl std::ops::Deref for DbTx<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn
    }
}

impl Drop for DbTx<'_> {
    fn drop(&mut self) {
        if !self.finished {
            // After a failed COMMIT SQLite may already have rolled back, in
            // which case this errors harmlessly.
            let _ = self.conn.execute_batch(Self::rollback_sql(self.savepoint));
        }
    }
}

pub struct Db {
    /// Declared before `conn` so the readers close first and the last close,
    /// which checkpoints the WAL, stays with the main connection.
    readers: Readers,
    /// Re-entrant so that [`Db::batch`] can hold the connection for a whole
    /// group of operations while each operation still locks it as usual on
    /// the same thread. Every other thread still gets exclusive access.
    conn: ReentrantMutex<Connection>,
    /// In-memory active-viewer-session counts, keyed by `stream_viewers.id`.
    /// This is the authoritative source for the per-viewer connection cap
    /// (`MAX_CONNECTIONS_PER_PLAY_KEY`) on this running node: it lets
    /// `player_try_acquire`/`player_update` enforce the cap without a
    /// `SELECT COUNT(*)` round trip on every play request. SQLite's
    /// `players` table remains the durable, authoritative record of session
    /// history; this map only mirrors *currently active* rows and is always
    /// mutated in the same critical section (`conn.lock()`) as the matching
    /// SQLite write, so the two never observably disagree. It starts empty
    /// on every `Db::open`, which already resets all `active` rows to 0 for
    /// the same reason (no session survives a process restart).
    active_player_counts: Mutex<HashMap<String, usize>>,
    /// Sessions counted in `active_player_counts` by [`Self::player_reserve`]
    /// whose `players` row isn't written yet (see
    /// [`Self::player_insert_reserved`]). [`Self::resync_active_player_counts`]
    /// adds them back, since the table can't know about them. Lock order:
    /// `active_player_counts` before this.
    unpersisted_player_counts: Mutex<HashMap<String, usize>>,
    /// Bumped on every write to `streams` or `stream_viewers` (an SQLite
    /// update hook) and on every raw [`Self::with_conn`] access, so
    /// `access_keys` can tell when it no longer matches the tables.
    auth_generation: Arc<AtomicU64>,
    /// Snapshot of every enabled play and publish key with its rows, used
    /// to authorize plays and publishes without a database round trip; only
    /// valid while its generation equals `auth_generation`. See
    /// [`Self::cached_play_key`] and [`Self::cached_publish_key`].
    access_keys: parking_lot::RwLock<KeySnapshot>,
    /// Latest not-yet-persisted stats per publisher/player row, queued by
    /// the RTMP poll threads and written in one transaction by
    /// [`Db::flush_pending_stats`]. Lock order: `conn` before this.
    pending_stats: Mutex<PendingStats>,
    /// Test hook: make the next [`Db::batch`] commit fail.
    #[cfg(test)]
    fail_next_batch_commit: std::sync::atomic::AtomicBool,
}

/// Every enabled play key with its viewer and stream rows, and every
/// enabled stream by publish key, as of `generation` (a value of
/// [`Db::auth_generation`]). `None` until the first [`Db::refresh_key_cache`].
#[derive(Default)]
struct KeySnapshot {
    generation: Option<u64>,
    play: HashMap<String, Arc<(StreamViewer, Stream)>>,
    publish: HashMap<String, Arc<Stream>>,
}

/// Stats rows waiting for [`Db::flush_pending_stats`], keyed by row id; a
/// newer queue for the same id replaces the older one.
#[derive(Default)]
struct PendingStats {
    publishers: HashMap<String, Publisher>,
    players: HashMap<String, Player>,
}

impl PendingStats {
    fn is_empty(&self) -> bool {
        self.publishers.is_empty() && self.players.is_empty()
    }
}

/// Max simultaneous RTMP play connections per play key (not configurable).
pub const MAX_CONNECTIONS_PER_PLAY_KEY: usize = 5;

#[derive(Debug, Clone, Default, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Stream {
    pub id: String,
    pub name: String,
    pub app: String,
    pub publish_key: String,
    pub play_key: String,
    pub stats_key: String,
    pub enabled: bool,
    pub created_at: i64,
}

/// Panel-managed play key for a stream (auto-generated `play_*` key).
#[derive(Debug, Clone, Default, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct StreamViewer {
    pub id: String,
    pub stream_id: String,
    pub name: String,
    pub play_key: String,
    pub enabled: bool,
    pub created_at: i64,
}

/// Publisher ownership row replicated via Raft when clustering is enabled.
#[derive(Debug, Clone, Default, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct StreamOwner {
    pub stream_id: String,
    pub owner_node_id: u64,
    pub epoch: u64,
    pub acquired_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerError {
    Conflict,
    /// Parent stream row is missing (e.g. delete finalized during acquire).
    NotFound,
    Db,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Publisher {
    pub id: String,
    pub stream_id: String,
    pub app: String,
    pub stream_name: String,
    pub video_codec: String,
    pub audio_codec: String,
    pub video_width: u32,
    pub video_height: u32,
    pub fps: f64,
    pub audio_sample_rate: u32,
    pub audio_channels: u32,
    pub bytes_in: u64,
    pub bitrate_kbps: f64,
    pub rtt_ms: f64,
    pub connected_at: i64,
    pub active: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Player {
    pub id: String,
    pub stream_id: String,
    /// Configured viewer slot this session authenticated with.
    pub viewer_id: String,
    pub app: String,
    pub stream_name: String,
    pub bytes_out: u64,
    pub bitrate_kbps: f64,
    pub rtt_ms: f64,
    pub connected_at: i64,
    pub active: bool,
}

// Stats-sample plumbing and a handful of CRUD methods below are part of the
// persistence API but have no production call site yet — they're exercised
// by tests and will be driven once the RTMP frame-stats and stream-management
// paths are wired up.
#[allow(dead_code)]
#[derive(Debug, Clone, Default, Serialize)]
pub struct StatSample {
    pub stream_id: String,
    pub bitrate_in_kbps: f64,
    pub fps: f64,
    pub width: u32,
    pub height: u32,
    pub video_codec: String,
    pub audio_codec: String,
    pub player_count: i32,
    pub ts: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAddError {
    Duplicate,
    Db,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewerAddError {
    Duplicate,
    /// The parent stream row is missing or mid-delete (`pending_delete=1`),
    /// so no viewer may be attached to it.
    ParentUnavailable,
    Db,
}

/// Outcome of [`Db::viewer_delete_if_not_last`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewerDeleteResult {
    Deleted,
    NotFound,
    LastRemaining,
    DbError,
}

/// Result of a single-row lookup: found, not found, or a real DB error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbLookup<T> {
    Ok(T),
    Missing,
    Failed,
}

/// Outcome of an identity-checked begin-delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDisableOutcome {
    /// The row was disabled and marked pending.
    Disabled,
    /// No row with that id exists.
    Missing,
    /// A different row (new `created_at`) now holds the id: the delete was
    /// accepted for the older row, so the replacement must stay untouched.
    Stale,
}

/// Deterministic fencing identity for a stream restored from a pre-token
/// snapshot or database. Every replica derives the same value from fields that
/// are identical in the replicated state, so an old snapshot cannot make one
/// node reject a valid begin-delete.
pub(crate) fn legacy_delete_token(id: &str, publish_key: &str) -> String {
    fn fnv1a64(seed: u64, bytes: &[u8]) -> u64 {
        let mut hash = seed;
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash
    }
    let mut out = String::with_capacity(32);
    for seed in [0xcbf2_9ce4_8422_2325u64, 0x9e37_79b9_7f4a_7c15u64] {
        let hash = fnv1a64(fnv1a64(seed, id.as_bytes()), publish_key.as_bytes());
        out.push_str(&format!("{hash:016x}"));
    }
    out
}

fn map_optional<T>(result: rusqlite::Result<T>) -> DbLookup<T> {
    match result.optional() {
        Ok(Some(v)) => DbLookup::Ok(v),
        Ok(None) => DbLookup::Missing,
        Err(e) => {
            crate::log_error!("DB query error: {e}");
            DbLookup::Failed
        }
    }
}

/// FNV-1a 64-bit hash, used to fingerprint access keys in log lines without
/// emitting any credential characters. Non-cryptographic: a collision only
/// makes two log entries ambiguous for an operator, never an auth decision.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[allow(dead_code)]
pub fn now_ts() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS settings (
  key TEXT PRIMARY KEY,
  val TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS streams (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  app TEXT NOT NULL DEFAULT 'live',
  publish_key TEXT UNIQUE NOT NULL,
  play_key TEXT UNIQUE NOT NULL,
  stats_key TEXT UNIQUE NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  pending_delete INTEGER NOT NULL DEFAULT 0,
  delete_token TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS publishers (
  id TEXT PRIMARY KEY,
  stream_id TEXT NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
  app TEXT NOT NULL DEFAULT '',
  stream_name TEXT NOT NULL DEFAULT '',
  video_codec TEXT NOT NULL DEFAULT '',
  audio_codec TEXT NOT NULL DEFAULT '',
  video_width INTEGER NOT NULL DEFAULT 0,
  video_height INTEGER NOT NULL DEFAULT 0,
  fps REAL NOT NULL DEFAULT 0,
  audio_sample_rate INTEGER NOT NULL DEFAULT 0,
  audio_channels INTEGER NOT NULL DEFAULT 0,
  bytes_in INTEGER NOT NULL DEFAULT 0,
  bitrate_kbps REAL NOT NULL DEFAULT 0,
  rtt_ms REAL NOT NULL DEFAULT 0,
  connected_at INTEGER NOT NULL,
  active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS players (
  id TEXT PRIMARY KEY,
  stream_id TEXT NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
  viewer_id TEXT NOT NULL DEFAULT '',
  app TEXT NOT NULL DEFAULT '',
  stream_name TEXT NOT NULL DEFAULT '',
  bytes_out INTEGER NOT NULL DEFAULT 0,
  bitrate_kbps REAL NOT NULL DEFAULT 0,
  rtt_ms REAL NOT NULL DEFAULT 0,
  connected_at INTEGER NOT NULL,
  active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS stats_samples (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  stream_id TEXT NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
  bitrate_in_kbps REAL NOT NULL DEFAULT 0,
  fps REAL NOT NULL DEFAULT 0,
  width INTEGER NOT NULL DEFAULT 0,
  height INTEGER NOT NULL DEFAULT 0,
  video_codec TEXT NOT NULL DEFAULT '',
  audio_codec TEXT NOT NULL DEFAULT '',
  player_count INTEGER NOT NULL DEFAULT 0,
  ts INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pub_stream ON publishers(stream_id);
CREATE INDEX IF NOT EXISTS idx_player_stream ON players(stream_id);
CREATE INDEX IF NOT EXISTS idx_stats_stream ON stats_samples(stream_id);
DROP INDEX IF EXISTS idx_pub_active;
DROP INDEX IF EXISTS idx_player_active;
CREATE INDEX IF NOT EXISTS idx_pub_live ON publishers(stream_id) WHERE active=1;
CREATE INDEX IF NOT EXISTS idx_player_live ON players(stream_id) WHERE active=1;
CREATE TABLE IF NOT EXISTS stream_viewers (
  id TEXT PRIMARY KEY,
  stream_id TEXT NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
  name TEXT NOT NULL DEFAULT '',
  play_key TEXT UNIQUE NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_viewer_stream ON stream_viewers(stream_id);
CREATE INDEX IF NOT EXISTS idx_viewer_play_key ON stream_viewers(play_key);
CREATE TABLE IF NOT EXISTS stream_owners (
  stream_id TEXT PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
  owner_node_id INTEGER NOT NULL,
  epoch INTEGER NOT NULL,
  acquired_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS raft_vote (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  vote_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS raft_log (
  log_index INTEGER PRIMARY KEY,
  entry_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS raft_meta (
  key TEXT PRIMARY KEY,
  val TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS raft_snapshots (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  meta_json TEXT NOT NULL,
  data BLOB NOT NULL
);
";

/// The on-disk file SQLite actually opened for the connection, or `None` when
/// the database has no backing file to restrict. [`Connection::path`] reports
/// what SQLite resolved the [`Db::open`] `path` to, so a percent-encoded
/// `file:` URI names the real file and an on-disk name that merely contains
/// `mode=memory` is still an on-disk database. It is `Some("")` for a
/// temporary or in-memory database.
fn on_disk_db_path(resolved: Option<&str>) -> Option<&str> {
    resolved.filter(|file| !file.is_empty())
}

/// WAL mode creates sibling `-wal`/`-shm` files; restrict all three so stream
/// keys stored in SQLite are not world-readable on multi-user hosts.
#[cfg(unix)]
fn restrict_db_file_permissions(resolved: Option<&str>) {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    // In-memory databases have no backing file to restrict.
    let Some(path) = on_disk_db_path(resolved) else {
        return;
    };

    let mode = fs::Permissions::from_mode(0o600);
    for candidate in [path, &format!("{path}-wal"), &format!("{path}-shm")] {
        if let Err(e) = fs::set_permissions(candidate, mode.clone()) {
            // -wal/-shm may not exist yet on a brand-new database.
            if candidate == path {
                crate::log_warn!("Could not restrict permissions on {candidate}: {e}");
            }
        }
    }
}

#[cfg(windows)]
fn restrict_db_file_permissions(resolved: Option<&str>) {
    use std::path::Path;
    use std::process::Command;

    let Some(path) = on_disk_db_path(resolved) else {
        return;
    };

    let username = std::env::var("USERNAME").unwrap_or_default();
    if username.is_empty() {
        return;
    }

    let grant = format!("{username}:(F)");
    for candidate in [path, &format!("{path}-wal"), &format!("{path}-shm")] {
        if !Path::new(candidate).exists() {
            continue;
        }
        match Command::new("icacls")
            .args([candidate, "/inheritance:r", "/grant:r", &grant])
            .status()
        {
            Ok(status) if status.success() => {}
            Ok(status) => {
                crate::log_warn!(
                    "Could not restrict permissions on {candidate}: icacls exited with {status}"
                );
            }
            Err(e) => {
                crate::log_warn!("Could not restrict permissions on {candidate}: {e}");
            }
        }
    }
}

impl Db {
    pub fn open(path: &str) -> rusqlite::Result<Db> {
        let mut conn = if path.is_empty() || path == ":memory:" {
            Connection::open(path)?
        } else {
            Connection::open_with_flags(path, on_disk_db_open_flags())?
        };
        conn.busy_timeout(std::time::Duration::from_millis(1000))?;
        // `synchronous=NORMAL` is the documented-safe pairing for WAL mode: it
        // still fsyncs at checkpoints (no corruption risk), it just skips the
        // fsync-per-commit that the default FULL setting does. Every RTMP
        // publish/play authorization commits a write transaction
        // (player_try_acquire, publisher inserts, etc.) from the single RTMP
        // poll thread, so under FULL, N simultaneous joins each block that
        // thread on their own fsync in turn — the dominant cost behind
        // per-connection join latency growing with concurrency (see
        // BENCHMARKS.md's 100-viewer numbers).
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;",
        )?;
        // rusqlite's per-connection prepared-statement cache defaults to 16
        // entries (LRU). This connection serves every distinct query shape in
        // this file on one shared `Mutex<Connection>`, so a small cache lets
        // an admin/list query (stream_list, viewer_list, ...) evict the hot
        // per-join query (`viewer_and_stream_by_play_key`) right before a
        // burst of concurrent viewers hits it. Headroom avoids that without
        // meaningfully growing memory use (each cached statement is small).
        conn.set_prepared_statement_cache_capacity(64);
        let auth_generation = Arc::new(AtomicU64::new(0));
        let hook_generation = Arc::clone(&auth_generation);
        // Catches every row write to these tables whatever issues it. Not
        // fired by SQLite's truncate optimization (an unqualified `DELETE
        // FROM`), which only raw `with_conn` callers use; that bumps too.
        conn.update_hook(Some(
            move |_: rusqlite::hooks::Action, _: &str, table: &str, _: i64| {
                if table == "streams" || table == "stream_viewers" {
                    hook_generation.fetch_add(1, Ordering::AcqRel);
                }
            },
        ))?;
        conn.execute_batch(SCHEMA)?;
        // Migrate pre-existing databases created before `pending_delete` was
        // added to the `streams` table (CREATE TABLE IF NOT EXISTS above is a
        // no-op on an already-existing table). Ignore the "duplicate column"
        // error on databases that already have it.
        match conn.execute(
            "ALTER TABLE streams ADD COLUMN pending_delete INTEGER NOT NULL DEFAULT 0",
            [],
        ) {
            Ok(_) => {}
            Err(e) if e.to_string().contains("duplicate column name") => {}
            Err(e) => return Err(e),
        }
        for sql in [
            "ALTER TABLE streams ADD COLUMN delete_token TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE publishers ADD COLUMN audio_sample_rate INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE publishers ADD COLUMN audio_channels INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE publishers ADD COLUMN rtt_ms INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE players ADD COLUMN viewer_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE players ADD COLUMN rtt_ms INTEGER NOT NULL DEFAULT 0",
        ] {
            match conn.execute(sql, []) {
                Ok(_) => {}
                Err(e) if e.to_string().contains("duplicate column name") => {}
                Err(e) => return Err(e),
            }
        }
        // Backfill a deterministic per-row identity for databases created
        // before `delete_token` existed. It must be identical on every node
        // (a random value per replica would make one node reject a valid
        // begin-delete), hence the derivation from replicated fields.
        let missing_tokens: Vec<(String, String)> = {
            let mut stmt =
                conn.prepare("SELECT id, publish_key FROM streams WHERE delete_token = ''")?;
            let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        for (id, publish_key) in missing_tokens {
            conn.execute(
                "UPDATE streams SET delete_token=? WHERE id=? AND delete_token=''",
                params![legacy_delete_token(&id, &publish_key), id],
            )?;
        }
        // `idx_player_viewer` is deliberately created here rather than in the
        // SCHEMA batch above: SCHEMA runs before these ALTERs, and on a database
        // created before `viewer_id` existed the `CREATE INDEX ... ON
        // players(viewer_id)` statement would abort the whole batch with
        // "no such column: viewer_id" before the migration below could run.
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_player_viewer ON players(viewer_id)",
            [],
        )?;
        let stale = conn
            .execute("UPDATE publishers SET active=0 WHERE active=1", [])
            .unwrap_or(0)
            + conn
                .execute("UPDATE players SET active=0 WHERE active=1", [])
                .unwrap_or(0);
        if stale > 0 {
            crate::log_info!("Cleared {stale} stale active publisher/player row(s) from prior run");
        }
        let _ = Self::audit_cross_stream_key_collisions(&conn);
        // Restrict the file SQLite resolved `path` to, not `path` itself: a
        // percent-encoded `file:` URI names a different on-disk file than the
        // literal text carries.
        restrict_db_file_permissions(conn.path());
        crate::log_info!("Database opened: {path}");
        let readers = Readers {
            path: on_disk_db_path(conn.path()).map(|_| path.to_string()),
            idle: Mutex::new(Vec::new()),
        };
        Ok(Db {
            readers,
            conn: ReentrantMutex::new(conn),
            active_player_counts: Mutex::new(HashMap::new()),
            unpersisted_player_counts: Mutex::new(HashMap::new()),
            auth_generation,
            access_keys: parking_lot::RwLock::new(KeySnapshot::default()),
            pending_stats: Mutex::new(PendingStats::default()),
            #[cfg(test)]
            fail_next_batch_commit: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Runs `f` on a read-only connection, inside one transaction so all its
    /// queries see the same committed state. Falls back to the main connection
    /// for an in-memory database or when the read-only one fails.
    ///
    /// Not for code that must see its own uncommitted [`Self::batch`] writes.
    fn read<R>(&self, f: impl Fn(&Connection) -> rusqlite::Result<R>) -> rusqlite::Result<R> {
        self.readers
            .read(&f)
            .unwrap_or_else(|| f(&self.conn.lock()))
    }

    /// Decrements the in-memory active-session count for `viewer_id`,
    /// removing the entry once it reaches zero. Pair with
    /// [`Self::player_count_try_incr`] (or reservation cancel) so the map
    /// never observes a state SQLite doesn't also have. Safe to call for a
    /// viewer with no tracked sessions (a no-op) so duplicate
    /// release/disconnect handling can never underflow.
    pub(crate) fn player_count_decr(&self, viewer_id: &str) {
        Self::decr_count(&mut self.active_player_counts.lock(), viewer_id);
    }

    /// Rebuild from durable rows when a release finds its row already gone.
    pub(crate) fn resync_player_counts(&self) {
        let conn = self.conn.lock();
        self.resync_active_player_counts(&conn);
    }

    /// Decrements `counts[key]`, removing the entry once it reaches zero.
    fn decr_count(counts: &mut HashMap<String, usize>, key: &str) {
        if let Some(count) = counts.get_mut(key) {
            if *count <= 1 {
                counts.remove(key);
            } else {
                *count -= 1;
            }
        }
    }

    /// Warns about access keys that were already shared across two or more
    /// distinct streams before global key uniqueness was enforced (e.g. a
    /// database populated by a pre-fix build). Such rows are not touched
    /// automatically — deleting or rotating a live credential out from under
    /// an operator is its own outage — but RTMP publish auth resolves
    /// `publish_key` directly, so an unresolved collision here means a play
    /// credential provisioned on one stream can still publish on another
    /// until an operator rotates the offending key.
    fn audit_cross_stream_key_collisions(conn: &Connection) -> u32 {
        let mut stmt = match conn.prepare(
            "WITH all_keys AS ( \
                 SELECT publish_key AS key, id AS stream_id FROM streams \
                 UNION ALL SELECT play_key, id FROM streams \
                 UNION ALL SELECT stats_key, id FROM streams \
                 UNION ALL SELECT play_key, stream_id FROM stream_viewers \
             ) \
             SELECT key, COUNT(DISTINCT stream_id) AS n FROM all_keys \
             GROUP BY key HAVING n > 1",
        ) {
            Ok(s) => s,
            Err(e) => {
                crate::log_error!("startup key-collision audit: prepare failed: {e}");
                return 0;
            }
        };
        let rows = match stmt.query_map([], |row| row.get::<_, String>(0)) {
            Ok(r) => r,
            Err(e) => {
                crate::log_error!("startup key-collision audit: query failed: {e}");
                return 0;
            }
        };
        let mut count = 0u32;
        for key in rows.flatten() {
            count += 1;
            // Never log the raw credential: these keys are live publish/play/
            // stats secrets and the log sink is not permission-restricted
            // (unlike the DB file). A stable non-reversible fingerprint (plus
            // length) still lets an operator identify the key to rotate.
            let key_fp = fnv1a64(key.as_bytes());
            crate::log_error!(
                "SECURITY: access key=<redacted> (len {}, key_fp={key_fp:016x}) is shared across \
                 multiple streams (pre-existing collision from before global key uniqueness was \
                 enforced). RTMP publish auth resolves publish_key directly, so this may let a play \
                 credential on one stream publish on another. Rotate the affected key(s) via the \
                 admin API.",
                key.len()
            );
        }
        if count > 0 {
            crate::log_error!(
                "SECURITY: {count} pre-existing cross-stream access-key collision(s) found at \
                 startup; see above for the affected keys"
            );
        }
        count
    }

    // ==================== SETTINGS ====================

    /// Returns the stored API token, or `Ok(None)` if none has been generated
    /// yet. Returns `Err` on a real database read failure so callers can
    /// distinguish "not found" from "broken DB".
    pub fn token_get(&self) -> Result<Option<String>, String> {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT val FROM settings WHERE key='api_token'",
            [],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|e| format!("DB error reading API token: {e}"))
        .map(|opt| opt.filter(|v| !v.is_empty()))
    }

    /// Persists `token` as the API token. Inserts a new row, or updates an
    /// existing row only when its value is empty (repairing a corrupted state).
    /// Returns `Ok(true)` if the token was written, `Ok(false)` if a non-empty
    /// token was already present (the caller should re-read with [`token_get`]
    /// to get the winner's value).
    pub fn token_set(&self, token: &str) -> Result<bool, String> {
        let conn = self.conn.lock();
        let rows = conn
            .execute(
                "INSERT INTO settings(key,val) VALUES('api_token',?) \
                 ON CONFLICT(key) DO UPDATE SET val=excluded.val \
                 WHERE settings.val=''",
                rusqlite::params![token],
            )
            .map_err(|e| format!("DB error persisting API token: {e}"))?;
        Ok(rows > 0)
    }

    /// Unconditionally replace the API token (Raft apply / snapshot install).
    /// Unlike [`token_set`], a non-empty local seed does not block the write.
    pub fn token_replace(&self, token: &str) -> Result<(), String> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO settings(key,val) VALUES('api_token',?) \
             ON CONFLICT(key) DO UPDATE SET val=excluded.val",
            rusqlite::params![token],
        )
        .map_err(|e| format!("DB error replacing API token: {e}"))?;
        Ok(())
    }

    // ==================== STREAMS ====================

    /// True when `key` is already used as any publish/play/stats key on a stream
    /// or as a configured viewer play key. Access keys must be globally unique so
    /// a play credential cannot double as a publish credential on another stream.
    pub fn access_key_globally_in_use(&self, key: &str) -> bool {
        let conn = self.conn.lock();
        Self::key_globally_in_use_locked(&conn, key)
    }

    /// Same check as [`Db::access_key_globally_in_use`] but taking an already-held
    /// connection so callers can run the check and the following insert under a
    /// single lock/transaction, closing the TOCTOU window between the two.
    fn key_globally_in_use_locked(conn: &Connection, key: &str) -> bool {
        if !crate::keygen::is_valid_access_key(key) {
            return false;
        }
        conn.query_row(
            "SELECT 1 FROM streams \
             WHERE publish_key=? OR play_key=? OR stats_key=? \
             UNION ALL \
             SELECT 1 FROM stream_viewers WHERE play_key=? \
             LIMIT 1",
            params![key, key, key, key],
            |_| Ok(()),
        )
        .optional()
        .map(|opt| opt.is_some())
        .unwrap_or(false)
    }

    /// Insert stream row only (no default viewer). Used by Raft snapshot/seed
    /// restores where viewers are applied explicitly with fixed IDs.
    pub fn stream_insert_only(&self, s: &Stream) -> std::result::Result<(), StreamAddError> {
        self.stream_insert_only_with_token(s, None)
    }

    /// Like [`Self::stream_insert_only`], but stores an explicit delete
    /// identity. Clustered seed applies must pass the token captured from the
    /// standalone row so every replica stores the same value; generating a
    /// fresh random token per replica would make a later fenced delete
    /// conflict on every node except the bootstrap node.
    pub fn stream_insert_only_with_token(
        &self,
        s: &Stream,
        delete_token: Option<&str>,
    ) -> std::result::Result<(), StreamAddError> {
        let conn = self.conn.lock();
        for key in [&s.publish_key, &s.play_key, &s.stats_key] {
            if Self::key_globally_in_use_locked(&conn, key) {
                return Err(StreamAddError::Duplicate);
            }
        }
        match conn.execute(
            "INSERT INTO streams \
             (id,name,app,publish_key,play_key,stats_key,enabled,created_at,delete_token) \
             VALUES (?,?,?,?,?,?,?,?,COALESCE(?,lower(hex(randomblob(16)))))",
            params![
                s.id,
                s.name,
                s.app,
                s.publish_key,
                s.play_key,
                s.stats_key,
                s.enabled,
                s.created_at,
                delete_token
            ],
        ) {
            Ok(_) => Ok(()),
            Err(e) => {
                crate::log_error!("Failed to insert stream {}: {e}", s.id);
                if matches!(
                    e,
                    rusqlite::Error::SqliteFailure(ref err, _)
                        if err.code == rusqlite::ErrorCode::ConstraintViolation
                ) {
                    Err(StreamAddError::Duplicate)
                } else {
                    Err(StreamAddError::Db)
                }
            }
        }
    }

    /// Insert stream + a pre-generated default viewer in one transaction.
    /// Raft nodes must use identical viewer IDs (no local keygen on apply).
    pub fn stream_add_with_viewer(
        &self,
        s: &Stream,
        viewer: &StreamViewer,
    ) -> std::result::Result<(), StreamAddError> {
        let token = crate::keygen::keygen_delete_token()
            .unwrap_or_else(|_| legacy_delete_token(&s.id, &s.publish_key));
        self.stream_add_with_viewer_with_token(s, viewer, &token)
    }

    /// Insert stream + viewer with an explicit delete identity.
    ///
    /// Clustered applies must pass the token carried in the replicated command
    /// so every replica stores the same value; generating it here would make a
    /// later begin-delete conflict on the other replicas.
    pub fn stream_add_with_viewer_with_token(
        &self,
        s: &Stream,
        viewer: &StreamViewer,
        delete_token: &str,
    ) -> std::result::Result<(), StreamAddError> {
        if viewer.stream_id != s.id || viewer.play_key != s.play_key {
            crate::log_error!(
                "stream_add_with_viewer: viewer stream_id/play_key mismatch for {}",
                s.id
            );
            return Err(StreamAddError::Db);
        }
        let conn = self.conn.lock();
        for key in [&s.publish_key, &s.play_key, &s.stats_key] {
            if Self::key_globally_in_use_locked(&conn, key) {
                return Err(StreamAddError::Duplicate);
            }
        }
        let tx = match DbTx::begin(&conn) {
            Ok(tx) => tx,
            Err(e) => {
                crate::log_error!("stream_add_with_viewer: begin tx failed: {e}");
                return Err(StreamAddError::Db);
            }
        };
        let stream_rc = tx.execute(
            "INSERT INTO streams \
             (id,name,app,publish_key,play_key,stats_key,enabled,created_at,delete_token) \
             VALUES (?,?,?,?,?,?,?,?,?)",
            params![
                s.id,
                s.name,
                s.app,
                s.publish_key,
                s.play_key,
                s.stats_key,
                s.enabled,
                s.created_at,
                delete_token
            ],
        );
        match stream_rc {
            Ok(_) => {}
            Err(e) => {
                crate::log_error!("Failed to add stream {}: {e}", s.id);
                if matches!(
                    e,
                    rusqlite::Error::SqliteFailure(ref err, _)
                        if err.code == rusqlite::ErrorCode::ConstraintViolation
                ) {
                    return Err(StreamAddError::Duplicate);
                }
                return Err(StreamAddError::Db);
            }
        }
        if tx
            .execute(
                "INSERT INTO stream_viewers (id,stream_id,name,play_key,enabled,created_at) \
                 VALUES (?,?,?,?,?,?)",
                params![
                    viewer.id,
                    viewer.stream_id,
                    viewer.name,
                    viewer.play_key,
                    viewer.enabled,
                    viewer.created_at
                ],
            )
            .is_err()
        {
            crate::log_error!("Failed to add default play key for stream {}", s.id);
            return Err(StreamAddError::Db);
        }
        match tx.commit() {
            Ok(()) => {
                crate::log_info!("Stream added: id={} app={}", s.id, s.app);
                Ok(())
            }
            Err(e) => {
                crate::log_error!("stream_add_with_viewer commit failed for {}: {e}", s.id);
                Err(StreamAddError::Db)
            }
        }
    }

    pub fn stream_add(&self, s: &Stream) -> std::result::Result<StreamViewer, StreamAddError> {
        let viewer_id = match crate::keygen::keygen_stream_key(crate::keygen::PREFIX_VIEWER_ID) {
            Ok(id) => id,
            Err(e) => {
                crate::log_error!("Failed to generate viewer id for stream {}: {e}", s.id);
                return Err(StreamAddError::Db);
            }
        };
        let viewer = StreamViewer {
            id: viewer_id,
            stream_id: s.id.clone(),
            name: "Player 1".to_string(),
            play_key: s.play_key.clone(),
            enabled: true,
            created_at: s.created_at,
        };
        self.stream_add_with_viewer(s, &viewer).map(|()| viewer)
    }

    /// Read/write generic settings keys (e.g. replicated `cluster_id`).
    pub fn setting_get(&self, key: &str) -> Option<String> {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT val FROM settings WHERE key=?",
            params![key],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
        .filter(|v| !v.is_empty())
    }

    pub fn setting_set(&self, key: &str, val: &str) -> Result<(), String> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO settings(key,val) VALUES(?,?) \
             ON CONFLICT(key) DO UPDATE SET val=excluded.val",
            params![key, val],
        )
        .map_err(|e| format!("DB error writing setting {key}: {e}"))?;
        Ok(())
    }

    fn load_stream_row(row: &rusqlite::Row) -> rusqlite::Result<Stream> {
        Self::load_stream_row_at(row, 0)
    }

    /// Like `load_stream_row`, but reads `STREAM_COLS` starting at column
    /// `offset` instead of 0 -- for a joined query that selects other
    /// columns first (see `viewer_and_stream_by_play_key`).
    fn load_stream_row_at(row: &rusqlite::Row, offset: usize) -> rusqlite::Result<Stream> {
        Ok(Stream {
            id: row.get(offset)?,
            name: row.get(offset + 1)?,
            app: row.get(offset + 2)?,
            publish_key: row.get(offset + 3)?,
            play_key: row.get(offset + 4)?,
            stats_key: row.get(offset + 5)?,
            enabled: row.get(offset + 6)?,
            created_at: row.get(offset + 7)?,
        })
    }

    const STREAM_COLS: &'static str =
        "id,name,app,publish_key,play_key,stats_key,enabled,created_at";

    pub fn stream_get(&self, id: &str) -> DbLookup<Stream> {
        let conn = self.conn.lock();
        map_optional(conn.query_row(
            &format!("SELECT {} FROM streams WHERE id=?", Self::STREAM_COLS),
            params![id],
            Self::load_stream_row,
        ))
    }

    /// Stream row and its delete identity from one read.
    ///
    /// The delete handler must not read `created_at` and the token with two
    /// queries: a replacement inserted between them would pair the old
    /// timestamp with the new token and disable the replacement.
    pub fn stream_get_with_token(&self, id: &str) -> DbLookup<(Stream, String)> {
        let conn = self.conn.lock();
        map_optional(conn.query_row(
            &format!(
                "SELECT {},delete_token FROM streams WHERE id=?",
                Self::STREAM_COLS
            ),
            params![id],
            |row| Ok((Self::load_stream_row(row)?, row.get(8)?)),
        ))
    }

    #[allow(dead_code)]
    pub fn stream_get_by_app(&self, app: &str, stream_name: &str) -> DbLookup<Stream> {
        let conn = self.conn.lock();
        map_optional(conn.query_row(
            &format!(
                "SELECT {} FROM streams WHERE app=? AND name=?",
                Self::STREAM_COLS
            ),
            params![app, stream_name],
            Self::load_stream_row,
        ))
    }

    pub fn stream_find_by_publish_key(&self, key: &str) -> DbLookup<Stream> {
        if !crate::keygen::is_valid_access_key(key) {
            return DbLookup::Missing;
        }
        let conn = self.conn.lock();
        map_optional(conn.query_row(
            &format!(
                "SELECT {} FROM streams WHERE publish_key=? AND enabled=1",
                Self::STREAM_COLS
            ),
            params![key],
            Self::load_stream_row,
        ))
    }

    /// Like `stream_find_by_publish_key`, but does not filter on `enabled` —
    /// used to distinguish a truly unknown/invalid key from one that
    /// belongs to a disabled/pending-delete stream, so the RTMP auth-failure
    /// rate limiter only counts the former as a credential mismatch.
    pub fn stream_find_by_publish_key_any(&self, key: &str) -> DbLookup<Stream> {
        if !crate::keygen::is_valid_access_key(key) {
            return DbLookup::Missing;
        }
        let conn = self.conn.lock();
        // Hot path: every publish attempt. Cached so the statement isn't
        // re-parsed and re-planned per request.
        map_optional(
            conn.prepare_cached(&format!(
                "SELECT {} FROM streams WHERE publish_key=?",
                Self::STREAM_COLS
            ))
            .and_then(|mut stmt| stmt.query_row(params![key], Self::load_stream_row)),
        )
    }

    pub fn stream_find_by_stats_key(&self, key: &str) -> DbLookup<Stream> {
        if !crate::keygen::is_valid_access_key(key) {
            return DbLookup::Missing;
        }
        let sql = format!(
            "SELECT {} FROM streams WHERE stats_key=? AND enabled=1",
            Self::STREAM_COLS
        );
        map_optional(self.read(|conn| {
            conn.prepare_cached(&sql)?
                .query_row(params![key], Self::load_stream_row)
        }))
    }

    /// Disable a stream and mark it as pending deletion, so new publish/play
    /// attempts are rejected while RTMP sessions drain and a crash before the
    /// delete finishes can be recovered on the next startup (see
    /// `stream_ids_pending_delete`). Returns `Some(true)` if updated,
    /// `Some(false)` if not found, `None` on DB error.
    pub fn stream_disable(&self, id: &str) -> Option<bool> {
        match self.stream_disable_expecting(id, None, None)? {
            StreamDisableOutcome::Disabled => Some(true),
            StreamDisableOutcome::Missing | StreamDisableOutcome::Stale => Some(false),
        }
    }

    /// Disable + mark pending only while the row still matches the identity a
    /// caller captured when the delete was accepted.
    ///
    /// A retried begin-delete is replicated, so the check has to happen in the
    /// same statement as the mutation: a local pre-read on a follower can lag
    /// behind the leader and would mark a *replacement* (same id, new row)
    /// pending, which the following finalize then deletes. `delete_token` is a
    /// per-row random value and is preferred over `created_at`, whose
    /// one-second resolution cannot distinguish a same-second replacement.
    pub fn stream_disable_expecting(
        &self,
        id: &str,
        expected_created_at: Option<i64>,
        expected_delete_token: Option<&str>,
    ) -> Option<StreamDisableOutcome> {
        let conn = self.conn.lock();
        let updated = match (expected_created_at, expected_delete_token) {
            (Some(expected), Some(token)) => conn.execute(
                "UPDATE streams SET enabled=0, pending_delete=1 \
                 WHERE id=? AND created_at=? AND delete_token=?",
                params![id, expected, token],
            ),
            (Some(expected), None) => conn.execute(
                "UPDATE streams SET enabled=0, pending_delete=1 \
                 WHERE id=? AND created_at=?",
                params![id, expected],
            ),
            (None, Some(token)) => conn.execute(
                "UPDATE streams SET enabled=0, pending_delete=1 \
                 WHERE id=? AND delete_token=?",
                params![id, token],
            ),
            (None, None) => conn.execute(
                "UPDATE streams SET enabled=0, pending_delete=1 WHERE id=?",
                params![id],
            ),
        };
        match updated {
            Ok(rows) if rows > 0 => Some(StreamDisableOutcome::Disabled),
            Ok(_) => match conn.query_row(
                "SELECT COUNT(*) FROM streams WHERE id=?",
                params![id],
                |row| row.get::<_, i64>(0),
            ) {
                Ok(0) => Some(StreamDisableOutcome::Missing),
                Ok(_) => Some(StreamDisableOutcome::Stale),
                Err(e) => {
                    crate::log_error!("stream_disable identity check failed for {id}: {e}");
                    None
                }
            },
            Err(e) => {
                crate::log_error!("stream_disable error for {id}: {e}");
                None
            }
        }
    }

    /// All per-stream delete identities, for the Raft app snapshot.
    pub fn stream_delete_tokens_result(&self) -> rusqlite::Result<Vec<(String, String)>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT id, delete_token FROM streams")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect()
    }

    /// Re-enable a stream after a failed delete rollback, clearing the
    /// pending-delete marker set by `stream_disable`.
    pub fn stream_set_enabled(&self, id: &str, enabled: bool) -> bool {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE streams SET enabled=?, pending_delete=0 WHERE id=?",
            params![enabled, id],
        )
        .map(|rows| rows > 0)
        .unwrap_or(false)
    }

    /// Disable a stream without touching `pending_delete`, so the marker a
    /// restart needs to finish a half-done delete survives the fallback.
    pub fn stream_set_enabled_preserving_pending_delete(&self, id: &str, enabled: bool) -> bool {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE streams SET enabled=? WHERE id=?",
            params![enabled, id],
        )
        .map(|rows| rows > 0)
        .unwrap_or(false)
    }

    /// Stream ids left mid-delete (`pending_delete=1`) by a prior process
    /// that crashed or was redeployed before finishing an async delete — see
    /// `handle_stream_delete`'s `202` path in `http.rs`. Distinct from
    /// `enabled=0`, which may also mark a stream an operator disabled
    /// without deleting it.
    pub fn stream_ids_pending_delete(&self) -> Vec<String> {
        let conn = self.conn.lock();
        let mut stmt = match conn.prepare("SELECT id FROM streams WHERE pending_delete=1") {
            Ok(s) => s,
            Err(e) => {
                crate::log_error!("stream_ids_pending_delete: prepare failed: {e}");
                return Vec::new();
            }
        };
        match stmt.query_map([], |row| row.get::<_, String>(0)) {
            Ok(rows) => rows.filter_map(Result::ok).collect(),
            Err(e) => {
                crate::log_error!("stream_ids_pending_delete: query failed: {e}");
                Vec::new()
            }
        }
    }

    #[allow(dead_code)]
    pub fn stream_update(&self, id: &str, s: &Stream) -> bool {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE streams SET name=?,app=?,publish_key=?,play_key=?,stats_key=?,enabled=? WHERE id=?",
            params![s.name, s.app, s.publish_key, s.play_key, s.stats_key, s.enabled, id],
        )
        .is_ok()
    }

    /// Returns `Some(true)` when `pending_delete=1`, `Some(false)` when the row
    /// exists and is not pending, `None` when the row is missing or on DB error.
    pub fn stream_pending_delete(&self, id: &str) -> Option<bool> {
        let conn = self.conn.lock();
        match conn.query_row(
            "SELECT pending_delete FROM streams WHERE id=?",
            params![id],
            |r| r.get::<_, i64>(0),
        ) {
            Ok(v) => Some(v != 0),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => {
                crate::log_error!("stream_pending_delete: lookup failed for {id}: {e}");
                None
            }
        }
    }

    /// Like [`Self::stream_delete`], but only when `pending_delete=1`.
    /// Returns `Some(false)` when the row is missing or not pending (stale
    /// finalize must be a no-op).
    pub fn stream_delete_if_pending(&self, id: &str) -> Option<bool> {
        let conn = self.conn.lock();
        let tx = match DbTx::begin(&conn) {
            Ok(tx) => tx,
            Err(e) => {
                crate::log_error!("DB error starting pending-delete transaction: {e}");
                return None;
            }
        };
        // Conditional delete under the same lock/transaction so
        // `stream_set_enabled` cannot restore the row in a gap before
        // cascade. `ON DELETE CASCADE` drops publishers/players/stats/viewers/owners.
        let result = tx.execute(
            "DELETE FROM streams WHERE id=? AND pending_delete=1",
            params![id],
        );
        match result {
            Ok(rows) => match tx.commit() {
                Ok(()) => {
                    // Cascade deleted the rows; rebuild the in-memory counters.
                    self.resync_active_player_counts(&conn);
                    Some(rows > 0)
                }
                Err(e) => {
                    crate::log_error!("DB pending-delete commit error for {id}: {e}");
                    None
                }
            },
            Err(e) => {
                crate::log_error!("DB pending-delete error for {id}: {e}");
                let _ = tx.rollback();
                None
            }
        }
    }

    /// Returns `Some(true)` = deleted, `Some(false)` = not found, `None` = DB error.
    pub fn stream_delete(&self, id: &str) -> Option<bool> {
        let conn = self.conn.lock();
        let tx = match DbTx::begin(&conn) {
            Ok(tx) => tx,
            Err(e) => {
                crate::log_error!("DB error starting cascade delete transaction: {e}");
                return None;
            }
        };

        let result = (|| -> rusqlite::Result<usize> {
            tx.execute("DELETE FROM publishers WHERE stream_id=?", params![id])?;
            tx.execute("DELETE FROM players WHERE stream_id=?", params![id])?;
            tx.execute("DELETE FROM stats_samples WHERE stream_id=?", params![id])?;
            tx.execute("DELETE FROM streams WHERE id=?", params![id])
        })();

        match result {
            Ok(rows) => match tx.commit() {
                Ok(()) => {
                    // The cascade removed players; release their slots.
                    self.resync_active_player_counts(&conn);
                    Some(rows > 0)
                }
                Err(e) => {
                    crate::log_error!("DB cascade delete commit error for {id}: {e}");
                    None
                }
            },
            Err(e) => {
                crate::log_error!("DB cascade delete error for {id}: {e}");
                let _ = tx.rollback();
                None
            }
        }
    }

    pub fn stream_list(&self) -> Vec<Stream> {
        match self.stream_list_checked() {
            Ok(list) => list,
            Err(e) => {
                crate::log_error!("stream_list: {e}");
                Vec::new()
            }
        }
    }

    /// Read every stream, failing on a prepare/query/row-decode error instead
    /// of returning a partial list. Admin/API callers that must not present a
    /// storage fault as an empty result use this variant.
    pub fn stream_list_checked(&self) -> Result<Vec<Stream>, String> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {} FROM streams ORDER BY created_at",
                Self::STREAM_COLS
            ))
            .map_err(|e| format!("prepare failed: {e}"))?;
        let rows = stmt
            .query_map([], Self::load_stream_row)
            .map_err(|e| format!("query failed: {e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("row decode failed: {e}"))?);
        }
        Ok(out)
    }

    /// Returns the ids of every stream. Callers testing many ids for
    /// existence (e.g. pruning stale media timelines) can do so with one
    /// query instead of a `stream_get` per id. `Failed` on any read/decode
    /// error so callers can fail safe rather than treat every id as deleted.
    pub fn stream_ids(&self) -> DbLookup<HashSet<String>> {
        let conn = self.conn.lock();
        let mut stmt = match conn.prepare("SELECT id FROM streams") {
            Ok(s) => s,
            Err(e) => {
                crate::log_error!("stream_ids: prepare failed: {e}");
                return DbLookup::Failed;
            }
        };
        let rows = match stmt.query_map([], |row| row.get::<_, String>(0)) {
            Ok(rows) => rows,
            Err(e) => {
                crate::log_error!("stream_ids: query failed: {e}");
                return DbLookup::Failed;
            }
        };
        let mut ids = HashSet::new();
        for row in rows {
            match row {
                Ok(id) => {
                    ids.insert(id);
                }
                Err(e) => {
                    crate::log_error!("stream_ids: row decode failed: {e}");
                    return DbLookup::Failed;
                }
            }
        }
        DbLookup::Ok(ids)
    }

    // ==================== STREAM VIEWERS (configured play keys) ====================

    fn load_viewer_row(row: &rusqlite::Row) -> rusqlite::Result<StreamViewer> {
        Ok(StreamViewer {
            id: row.get(0)?,
            stream_id: row.get(1)?,
            name: row.get(2)?,
            play_key: row.get(3)?,
            enabled: row.get(4)?,
            created_at: row.get(5)?,
        })
    }

    const VIEWER_COLS: &'static str = "id,stream_id,name,play_key,enabled,created_at";

    pub fn viewer_add(&self, v: &StreamViewer) -> Result<(), ViewerAddError> {
        let conn = self.conn.lock();
        // Default viewer shares the stream's play_key (both rows hold it). Allow
        // that pairing; still reject when another viewer already owns the key or
        // when the key collides with a different stream's access keys.
        let parent_play: Option<String> = match conn.query_row(
            "SELECT play_key FROM streams WHERE id=?",
            params![v.stream_id],
            |r| r.get(0),
        ) {
            Ok(k) => Some(k),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => {
                crate::log_error!("viewer_add: parent play_key lookup failed: {e}");
                return Err(ViewerAddError::Db);
            }
        };
        let is_default_play = parent_play.as_deref() == Some(v.play_key.as_str());
        if is_default_play {
            let taken = match conn
                .query_row(
                    "SELECT 1 FROM stream_viewers WHERE play_key=? LIMIT 1",
                    params![v.play_key],
                    |_| Ok(true),
                )
                .optional()
            {
                Ok(opt) => opt.is_some(),
                Err(e) => {
                    crate::log_error!("viewer_add: play_key taken check failed: {e}");
                    return Err(ViewerAddError::Db);
                }
            };
            if taken {
                return Err(ViewerAddError::Duplicate);
            }
        } else if Self::key_globally_in_use_locked(&conn, &v.play_key) {
            return Err(ViewerAddError::Duplicate);
        }
        // The parent check is part of the INSERT itself so a delete starting
        // after the caller's read cannot slip a viewer in behind it:
        // `stream_disable` sets `pending_delete=1` in its own write, and this
        // statement sees either that write or none of it. Zero rows also
        // means the parent row is gone entirely.
        match conn.execute(
            "INSERT INTO stream_viewers (id,stream_id,name,play_key,enabled,created_at) \
             SELECT ?,?,?,?,?,? FROM streams WHERE id=? AND pending_delete=0",
            params![
                v.id,
                v.stream_id,
                v.name,
                v.play_key,
                v.enabled,
                v.created_at,
                v.stream_id
            ],
        ) {
            Ok(0) => Err(ViewerAddError::ParentUnavailable),
            Ok(_) => Ok(()),
            Err(e) => {
                crate::log_error!("viewer_add insert failed for {}: {e}", v.id);
                // Only UNIQUE/PRIMARY KEY collisions are Duplicate. Trigger
                // RAISE(FAIL) and other constraint codes stay Db so callers
                // (HTTP 500 vs 409) can tell them apart.
                if matches!(
                    e,
                    rusqlite::Error::SqliteFailure(ref err, _)
                        if err.code == rusqlite::ErrorCode::ConstraintViolation
                            && matches!(
                                err.extended_code.get(),
                                rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
                                    | rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
                            )
                ) {
                    Err(ViewerAddError::Duplicate)
                } else {
                    Err(ViewerAddError::Db)
                }
            }
        }
    }

    pub fn viewer_list(&self, stream_id: &str) -> Vec<StreamViewer> {
        match self.viewer_list_checked(stream_id) {
            Ok(v) => v,
            Err(e) => {
                crate::log_error!("{e}");
                Vec::new()
            }
        }
    }

    /// Like [`Self::viewer_list`], but surfaces prepare/query/decode failures
    /// instead of returning an empty list (which would look like "no viewers").
    pub fn viewer_list_checked(&self, stream_id: &str) -> Result<Vec<StreamViewer>, String> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare_cached(&format!(
                "SELECT {} FROM stream_viewers WHERE stream_id=? ORDER BY created_at",
                Self::VIEWER_COLS
            ))
            .map_err(|e| format!("viewer_list: prepare failed: {e}"))?;
        let rows = stmt
            .query_map(params![stream_id], Self::load_viewer_row)
            .map_err(|e| format!("viewer_list: query failed: {e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("viewer_list: row decode failed: {e}"))?);
        }
        Ok(out)
    }

    pub fn viewer_find_by_play_key(&self, key: &str) -> DbLookup<StreamViewer> {
        if !crate::keygen::is_valid_access_key(key) {
            return DbLookup::Missing;
        }
        let conn = self.conn.lock();
        map_optional(conn.query_row(
            &format!(
                "SELECT {} FROM stream_viewers WHERE play_key=? AND enabled=1",
                Self::VIEWER_COLS
            ),
            params![key],
            Self::load_viewer_row,
        ))
    }

    /// Combined viewer+stream lookup for the play-authorization hot path:
    /// one query and one lock acquisition instead of
    /// `viewer_find_by_play_key` followed by `stream_get`. Both lookups were
    /// already indexed (`stream_viewers.play_key` is `UNIQUE`, `streams.id`
    /// is the primary key), so this removes a round trip, not a missing
    /// index. Semantics are unchanged: `Missing` for an invalid/unknown/
    /// disabled play key, exactly as the two-query path returned.
    pub fn viewer_and_stream_by_play_key(&self, key: &str) -> DbLookup<(StreamViewer, Stream)> {
        if !crate::keygen::is_valid_access_key(key) {
            return DbLookup::Missing;
        }
        // `VIEWER_COLS`/`STREAM_COLS` are `const`, so this query text and the
        // viewer/stream column split point are the same on every call. Every
        // concurrent viewer join runs this lookup (it's the first DB hit in
        // `try_authorize_play`), so build the SQL once instead of
        // re-`format!`-ing and re-parsing it per join, and reuse the parsed
        // statement via `prepare_cached` instead of `query_row`'s
        // prepare-then-immediately-finalize.
        static QUERY: std::sync::LazyLock<(String, usize)> = std::sync::LazyLock::new(|| {
            let viewer_cols: Vec<String> = Db::VIEWER_COLS
                .split(',')
                .map(|c| format!("sv.{c}"))
                .collect();
            let stream_cols: Vec<String> = Db::STREAM_COLS
                .split(',')
                .map(|c| format!("s.{c}"))
                .collect();
            let viewer_col_count = viewer_cols.len();
            let sql = format!(
                "SELECT {},{} FROM stream_viewers sv \
                 JOIN streams s ON s.id = sv.stream_id \
                 WHERE sv.play_key=?1 AND sv.enabled=1",
                viewer_cols.join(","),
                stream_cols.join(","),
            );
            (sql, viewer_col_count)
        });
        let (sql, viewer_col_count) = &*QUERY;
        let conn = self.conn.lock();
        let mut stmt = match conn.prepare_cached(sql) {
            Ok(s) => s,
            Err(e) => {
                crate::log_error!("viewer_and_stream_by_play_key: prepare failed: {e}");
                return DbLookup::Failed;
            }
        };
        map_optional(stmt.query_row(params![key], |row| {
            let viewer = Self::load_viewer_row(row)?;
            let stream = Self::load_stream_row_at(row, *viewer_col_count)?;
            Ok((viewer, stream))
        }))
    }

    /// Current [`Self::auth_generation`] value.
    fn auth_generation(&self) -> u64 {
        self.auth_generation.load(Ordering::Acquire)
    }

    /// The viewer and stream for an enabled `key`, from the in-memory
    /// snapshot, or `None` when the key isn't in it or the snapshot is out
    /// of date (the caller then falls back to
    /// [`Self::viewer_and_stream_by_play_key`]). A hit reflects the tables
    /// as of the last write to them, like a fresh query would.
    pub fn cached_play_key(&self, key: &str) -> Option<Arc<(StreamViewer, Stream)>> {
        let snapshot = self.access_keys.read();
        if snapshot.generation != Some(self.auth_generation()) {
            return None;
        }
        snapshot.play.get(key).cloned()
    }

    /// The enabled stream whose publish key is `key`, from the same
    /// snapshot as [`Self::cached_play_key`] and under the same rules.
    pub fn cached_publish_key(&self, key: &str) -> Option<Arc<Stream>> {
        let snapshot = self.access_keys.read();
        if snapshot.generation != Some(self.auth_generation()) {
            return None;
        }
        snapshot.publish.get(key).cloned()
    }

    /// Reloads the key snapshot if a write to `streams` or `stream_viewers`
    /// has happened since it was taken. Cheap when nothing changed;
    /// otherwise one query over every enabled viewer and one over every
    /// enabled stream.
    pub fn refresh_key_cache(&self) {
        let generation = self.auth_generation();
        if self.access_keys.read().generation == Some(generation) {
            return;
        }
        let viewer_cols: Vec<String> = Self::VIEWER_COLS
            .split(',')
            .map(|c| format!("sv.{c}"))
            .collect();
        let stream_cols: Vec<String> = Self::STREAM_COLS
            .split(',')
            .map(|c| format!("s.{c}"))
            .collect();
        let sql = format!(
            "SELECT {},{} FROM stream_viewers sv \
             JOIN streams s ON s.id = sv.stream_id WHERE sv.enabled=1",
            viewer_cols.join(","),
            stream_cols.join(","),
        );
        let publish_sql = format!("SELECT {} FROM streams WHERE enabled=1", Self::STREAM_COLS);
        let (generation, play, publish) = {
            let conn = self.conn.lock();
            // Taken under the connection lock, before the query: any write
            // after this point bumps the generation past it, so a snapshot
            // missing that write is never used.
            let generation = self.auth_generation();
            let play = conn.prepare(&sql).and_then(|mut stmt| {
                stmt.query_map([], |row| {
                    let viewer = Self::load_viewer_row(row)?;
                    let stream = Self::load_stream_row_at(row, viewer_cols.len())?;
                    Ok((viewer.play_key.clone(), Arc::new((viewer, stream))))
                })?
                .collect::<rusqlite::Result<HashMap<_, _>>>()
            });
            let publish = conn.prepare(&publish_sql).and_then(|mut stmt| {
                stmt.query_map([], |row| {
                    let stream = Self::load_stream_row(row)?;
                    Ok((stream.publish_key.clone(), Arc::new(stream)))
                })?
                .collect::<rusqlite::Result<HashMap<_, _>>>()
            });
            match (play, publish) {
                (Ok(play), Ok(publish)) => (generation, play, publish),
                (Err(e), _) | (_, Err(e)) => {
                    crate::log_error!("refresh_key_cache: query failed: {e}");
                    return;
                }
            }
        };
        let mut snapshot = self.access_keys.write();
        snapshot.generation = Some(generation);
        snapshot.play = play;
        snapshot.publish = publish;
    }

    pub fn viewer_get(&self, stream_id: &str, viewer_id: &str) -> DbLookup<StreamViewer> {
        let conn = self.conn.lock();
        map_optional(conn.query_row(
            &format!(
                "SELECT {} FROM stream_viewers WHERE stream_id=? AND id=?",
                Self::VIEWER_COLS
            ),
            params![stream_id, viewer_id],
            Self::load_viewer_row,
        ))
    }

    /// True when any viewer row with this id still exists (any stream).
    pub fn viewer_exists(&self, viewer_id: &str) -> bool {
        let conn = self.conn.lock();
        match conn.query_row(
            "SELECT 1 FROM stream_viewers WHERE id=? LIMIT 1",
            params![viewer_id],
            |_| Ok(()),
        ) {
            Ok(()) => true,
            Err(rusqlite::Error::QueryReturnedNoRows) => false,
            Err(e) => {
                crate::log_error!("viewer_exists failed: {e}");
                // Fail closed: treat as present so spoofed revokes are ignored
                // until the DB is readable again.
                true
            }
        }
    }

    /// Returns `Some(true)` if deleted, `Some(false)` if not found, `None` on DB error.
    pub fn viewer_delete(&self, stream_id: &str, viewer_id: &str) -> Option<bool> {
        let conn = self.conn.lock();
        match conn.execute(
            "DELETE FROM stream_viewers WHERE stream_id=? AND id=?",
            params![stream_id, viewer_id],
        ) {
            Ok(rows) => Some(rows > 0),
            Err(e) => {
                crate::log_error!("viewer_delete error for {viewer_id}: {e}");
                None
            }
        }
    }

    /// Delete a play key only when another key remains. Holds the DB mutex
    /// across the count and delete so two concurrent last-key deletes cannot
    /// both succeed.
    pub fn viewer_delete_if_not_last(
        &self,
        stream_id: &str,
        viewer_id: &str,
    ) -> ViewerDeleteResult {
        let conn = self.conn.lock();
        let count: i64 = match conn.query_row(
            "SELECT COUNT(*) FROM stream_viewers WHERE stream_id=?",
            params![stream_id],
            |r| r.get(0),
        ) {
            Ok(n) => n,
            Err(e) => {
                crate::log_error!("viewer_delete_if_not_last count failed for {stream_id}: {e}");
                return ViewerDeleteResult::DbError;
            }
        };
        let exists = match conn.query_row(
            "SELECT 1 FROM stream_viewers WHERE stream_id=? AND id=?",
            params![stream_id, viewer_id],
            |_| Ok(()),
        ) {
            Ok(()) => true,
            Err(rusqlite::Error::QueryReturnedNoRows) => false,
            Err(e) => {
                crate::log_error!("viewer_delete_if_not_last lookup failed for {viewer_id}: {e}");
                return ViewerDeleteResult::DbError;
            }
        };
        if !exists {
            return ViewerDeleteResult::NotFound;
        }
        if count <= 1 {
            return ViewerDeleteResult::LastRemaining;
        }
        match conn.execute(
            "DELETE FROM stream_viewers WHERE stream_id=? AND id=?",
            params![stream_id, viewer_id],
        ) {
            Ok(rows) if rows > 0 => ViewerDeleteResult::Deleted,
            Ok(_) => ViewerDeleteResult::NotFound,
            Err(e) => {
                crate::log_error!("viewer_delete_if_not_last delete failed for {viewer_id}: {e}");
                ViewerDeleteResult::DbError
            }
        }
    }

    /// Mark active player sessions for a revoked viewer slot inactive, and
    /// drop its in-memory active-session count to match what remains —
    /// every session this viewer had is gone after this call, however it
    /// got there (including a row that was skipped rather than updated, e.g.
    /// a Raft snapshot install that drops it entirely; see
    /// `install_app_snapshot`). In-flight reservations
    /// ([`Self::player_reserve`]) whose row is not written yet stay counted:
    /// that row is still coming and must keep occupying a slot.
    pub fn players_deactivate_for_viewer(&self, viewer_id: &str) -> bool {
        let conn = self.conn.lock();
        let ok = conn
            .execute(
                "UPDATE players SET active=0 WHERE viewer_id=? AND active=1",
                params![viewer_id],
            )
            .is_ok();
        if ok {
            // Lock order: `active_player_counts` before
            // `unpersisted_player_counts`.
            let mut counts = self.active_player_counts.lock();
            let pending = self
                .unpersisted_player_counts
                .lock()
                .get(viewer_id)
                .copied()
                .unwrap_or(0);
            if pending == 0 {
                counts.remove(viewer_id);
            } else {
                counts.insert(viewer_id.to_string(), pending);
            }
        }
        ok
    }

    /// List every viewer across all streams (used for cluster bootstrap seed).
    pub fn viewer_list_all(&self) -> Vec<StreamViewer> {
        let conn = self.conn.lock();
        let mut stmt = match conn.prepare(&format!(
            "SELECT {} FROM stream_viewers ORDER BY created_at",
            Self::VIEWER_COLS
        )) {
            Ok(s) => s,
            Err(e) => {
                crate::log_error!("viewer_list_all: prepare failed: {e}");
                return Vec::new();
            }
        };
        stmt.query_map([], Self::load_viewer_row)
            .map(|rows| rows.filter_map(|r| r.ok()).collect())
            .unwrap_or_default()
    }

    // ==================== STREAM OWNERS (cluster) ====================

    pub fn stream_owner_get(&self, stream_id: &str) -> Option<StreamOwner> {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT stream_id, owner_node_id, epoch, acquired_at FROM stream_owners WHERE stream_id=?",
            params![stream_id],
            |row| {
                Ok(StreamOwner {
                    stream_id: row.get(0)?,
                    owner_node_id: row.get::<_, i64>(1)? as u64,
                    epoch: row.get::<_, i64>(2)? as u64,
                    acquired_at: row.get(3)?,
                })
            },
        )
        .optional()
        .ok()
        .flatten()
    }

    /// List every stream owner (used for cluster bootstrap / OwnershipTracker hydrate).
    /// Fallible variant for Raft snapshot builds — does not swallow SQLite errors.
    pub fn stream_owner_list_result(&self) -> Result<Vec<StreamOwner>, String> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare("SELECT stream_id, owner_node_id, epoch, acquired_at FROM stream_owners")
            .map_err(|e| format!("stream_owner_list prepare: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok(StreamOwner {
                    stream_id: row.get(0)?,
                    owner_node_id: row.get::<_, i64>(1)? as u64,
                    epoch: row.get::<_, i64>(2)? as u64,
                    acquired_at: row.get(3)?,
                })
            })
            .map_err(|e| format!("stream_owner_list query: {e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("stream_owner_list row: {e}"))?);
        }
        Ok(out)
    }

    /// Read all Raft-replicated app tables + settings from one SQLite snapshot
    /// transaction so a concurrent apply cannot interleave mid-read. The
    /// pending-delete stream ids are read in the same transaction so the
    /// snapshot is internally consistent (a stream's `enabled` flag and its
    /// pending-delete state cannot disagree).
    #[cfg(feature = "cluster")]
    #[allow(clippy::type_complexity)]
    pub fn read_replicated_snapshot(
        &self,
    ) -> Result<
        (
            Vec<Stream>,
            Vec<StreamViewer>,
            Vec<StreamOwner>,
            Option<String>,
            Option<String>,
            Vec<String>,
        ),
        String,
    > {
        let conn = self.conn.lock();
        let tx = DbTx::begin(&conn).map_err(|e| format!("snapshot tx begin: {e}"))?;

        let mut stmt = tx
            .prepare(&format!(
                "SELECT {} FROM streams ORDER BY created_at",
                Self::STREAM_COLS
            ))
            .map_err(|e| format!("snapshot streams prepare: {e}"))?;
        let stream_rows = stmt
            .query_map([], Self::load_stream_row)
            .map_err(|e| format!("snapshot streams query: {e}"))?;
        let mut streams = Vec::new();
        for row in stream_rows {
            streams.push(row.map_err(|e| format!("snapshot streams row: {e}"))?);
        }
        drop(stmt);

        let mut stmt = tx
            .prepare(&format!(
                "SELECT {} FROM stream_viewers ORDER BY created_at",
                Self::VIEWER_COLS
            ))
            .map_err(|e| format!("snapshot viewers prepare: {e}"))?;
        let viewer_rows = stmt
            .query_map([], Self::load_viewer_row)
            .map_err(|e| format!("snapshot viewers query: {e}"))?;
        let mut viewers = Vec::new();
        for row in viewer_rows {
            viewers.push(row.map_err(|e| format!("snapshot viewers row: {e}"))?);
        }
        drop(stmt);

        let mut stmt = tx
            .prepare("SELECT stream_id, owner_node_id, epoch, acquired_at FROM stream_owners")
            .map_err(|e| format!("snapshot owners prepare: {e}"))?;
        let owner_rows = stmt
            .query_map([], |row| {
                Ok(StreamOwner {
                    stream_id: row.get(0)?,
                    owner_node_id: row.get::<_, i64>(1)? as u64,
                    epoch: row.get::<_, i64>(2)? as u64,
                    acquired_at: row.get(3)?,
                })
            })
            .map_err(|e| format!("snapshot owners query: {e}"))?;
        let mut owners = Vec::new();
        for row in owner_rows {
            owners.push(row.map_err(|e| format!("snapshot owners row: {e}"))?);
        }
        drop(stmt);

        let api_token: Option<String> = tx
            .query_row(
                "SELECT val FROM settings WHERE key='api_token'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(|e| format!("snapshot api_token: {e}"))?
            .filter(|v| !v.is_empty());

        let cluster_id: Option<String> = tx
            .query_row(
                "SELECT val FROM settings WHERE key=?",
                params!["cluster_id"],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(|e| format!("snapshot cluster_id: {e}"))?
            .filter(|v| !v.is_empty());

        let mut stmt = tx
            .prepare("SELECT id FROM streams WHERE pending_delete=1")
            .map_err(|e| format!("snapshot pending_delete prepare: {e}"))?;
        let pending_rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| format!("snapshot pending_delete query: {e}"))?;
        let mut pending_delete_stream_ids = Vec::new();
        for row in pending_rows {
            pending_delete_stream_ids
                .push(row.map_err(|e| format!("snapshot pending_delete row: {e}"))?);
        }
        drop(stmt);

        // Read-only snapshot: rollback is fine (no writes).
        let _ = tx.rollback();
        Ok((
            streams,
            viewers,
            owners,
            api_token,
            cluster_id,
            pending_delete_stream_ids,
        ))
    }

    pub fn stream_owner_list(&self) -> Vec<StreamOwner> {
        self.stream_owner_list_result().unwrap_or_else(|e| {
            crate::log_error!("stream_owner_list: {e}");
            Vec::new()
        })
    }

    /// Acquire ownership when free or already owned by the same node.
    /// Returns the epoch stored on success.
    pub fn stream_owner_acquire(
        &self,
        stream_id: &str,
        node_id: u64,
        epoch: u64,
        acquired_at: i64,
    ) -> Result<u64, OwnerError> {
        let conn = self.conn.lock();
        let tx = DbTx::begin(&conn).map_err(|_| OwnerError::Db)?;
        let stream_ok: Option<(i64, i64)> = tx
            .query_row(
                "SELECT enabled, pending_delete FROM streams WHERE id=?",
                params![stream_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| OwnerError::Db)?;
        match stream_ok {
            Some((enabled, pending_delete)) if enabled != 0 && pending_delete == 0 => {}
            // Missing, disabled, or mid-delete — semantic reject, not storage Error.
            _ => return Err(OwnerError::NotFound),
        }
        let existing: Option<(i64, i64)> = tx
            .query_row(
                "SELECT owner_node_id, epoch FROM stream_owners WHERE stream_id=?",
                params![stream_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| OwnerError::Db)?;
        if let Some((owner, _ep)) = existing {
            if owner as u64 != node_id {
                return Err(OwnerError::Conflict);
            }
            tx.execute(
                "UPDATE stream_owners SET epoch=?, acquired_at=? WHERE stream_id=?",
                params![epoch as i64, acquired_at, stream_id],
            )
            .map_err(|_| OwnerError::Db)?;
        } else {
            tx.execute(
                "INSERT INTO stream_owners(stream_id, owner_node_id, epoch, acquired_at) VALUES (?,?,?,?)",
                params![stream_id, node_id as i64, epoch as i64, acquired_at],
            )
            .map_err(|_| OwnerError::Db)?;
        }
        tx.commit().map_err(|_| OwnerError::Db)?;
        Ok(epoch)
    }

    /// Release ownership only when the epoch matches (fencing).
    /// `Ok(true)` = row deleted, `Ok(false)` = already released / epoch mismatch,
    /// `Err(OwnerError::Db)` = SQLite failure.
    pub fn stream_owner_release(&self, stream_id: &str, epoch: u64) -> Result<bool, OwnerError> {
        let conn = self.conn.lock();
        match conn.execute(
            "DELETE FROM stream_owners WHERE stream_id=? AND epoch=?",
            params![stream_id, epoch as i64],
        ) {
            Ok(n) => Ok(n > 0),
            Err(e) => {
                crate::log_error!("stream_owner_release failed for {stream_id}: {e}");
                Err(OwnerError::Db)
            }
        }
    }

    pub fn stream_owners_release_for_node(
        &self,
        node_id: u64,
        max_epoch: u64,
    ) -> Result<usize, OwnerError> {
        let conn = self.conn.lock();
        // Epochs are Raft log indexes (i64); clamp the "unbounded" sentinel so
        // it cannot wrap to -1 and match nothing.
        let max_epoch = i64::try_from(max_epoch).unwrap_or(i64::MAX);
        match conn.execute(
            "DELETE FROM stream_owners WHERE owner_node_id=? AND epoch<=?",
            params![node_id as i64, max_epoch],
        ) {
            Ok(n) => Ok(n),
            Err(e) => {
                crate::log_error!("stream_owners_release_for_node failed for {node_id}: {e}");
                Err(OwnerError::Db)
            }
        }
    }

    /// True when this DB already has raft log/vote/meta/snapshot state (joining a
    /// cluster with leftover raft state from another cluster is refused unless
    /// `check_join_reseed` treats it as same-cluster resume).
    pub fn raft_has_state(&self) -> bool {
        let conn = self.conn.lock();
        let vote: i64 = conn
            .query_row("SELECT COUNT(*) FROM raft_vote", [], |r| r.get(0))
            .unwrap_or(0);
        let logs: i64 = conn
            .query_row("SELECT COUNT(*) FROM raft_log", [], |r| r.get(0))
            .unwrap_or(0);
        let meta: i64 = conn
            .query_row("SELECT COUNT(*) FROM raft_meta", [], |r| r.get(0))
            .unwrap_or(0);
        let snaps: i64 = conn
            .query_row("SELECT COUNT(*) FROM raft_snapshots", [], |r| r.get(0))
            .unwrap_or(0);
        vote > 0 || logs > 0 || meta > 0 || snaps > 0
    }

    /// True when durable app tables have content that would conflict with a
    /// join that expects an empty learner DB.
    pub fn has_populated_app_state(&self) -> bool {
        let conn = self.conn.lock();
        let streams: i64 = conn
            .query_row("SELECT COUNT(*) FROM streams", [], |r| r.get(0))
            .unwrap_or(0);
        streams > 0
    }

    /// Low-level access for Raft storage (same mutex as the rest of `Db`).
    #[cfg(any(feature = "cluster", feature = "test-support", test))]
    pub fn with_conn<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&Connection) -> R,
    {
        let conn = self.conn.lock();
        // Raw access may rewrite `streams`/`stream_viewers` in ways the
        // update hook misses (see `Db::open`).
        self.auth_generation.fetch_add(1, Ordering::AcqRel);
        f(&conn)
    }

    /// Upgrade commits to power-loss durability for the cluster's Raft storage.
    ///
    /// Openraft requires `save_vote` and `append` to be on disk before they
    /// return. WAL with `synchronous=NORMAL` survives a process crash but not a
    /// power loss, so a node could forget a vote it granted (two leaders in one
    /// term) or an entry it acknowledged. Cluster mode therefore pays the
    /// fsync-per-commit cost that standalone mode deliberately avoids.
    ///
    /// An in-memory database has no file to fsync; accepting one here would
    /// silently break the same contract, so cluster mode rejects it.
    #[cfg(any(feature = "cluster", feature = "test-support", test))]
    pub fn require_durable_commits(&self) -> Result<(), String> {
        self.with_conn(|conn| {
            let file: String = conn
                .query_row("PRAGMA database_list", [], |row| row.get(2))
                .map_err(|e| e.to_string())?;
            if file.is_empty() {
                return Err(
                    "cluster mode requires a file-backed database; in-memory SQLite \
                     cannot persist Raft votes or log entries"
                        .to_string(),
                );
            }
            conn.pragma_update(None, "synchronous", "FULL")
                .map_err(|e| e.to_string())
        })
    }

    /// Group commit: run `f` -- typically several independent operations,
    /// each using its own [`DbTx`] as usual -- inside one SQLite transaction
    /// on this thread, holding the connection for the duration so no other
    /// thread's statements interleave. Each operation's `DbTx` becomes a
    /// savepoint, so it still commits or rolls back on its own, but the WAL
    /// commit is paid once for the whole group instead of once per
    /// operation (~4x less per-operation cost at a batch of 30).
    ///
    /// Returns `f`'s result and whether the outer commit succeeded. On
    /// failure everything in the group is rolled back and the in-memory
    /// active-viewer counts are resynced from the table; the caller must
    /// then treat each operation's outcome as failed. If the outer
    /// transaction can't even be opened, `f` runs unbatched (each operation
    /// commits itself) and the result counts as committed.
    pub fn batch<R>(&self, f: impl FnOnce() -> R) -> (R, bool) {
        let conn = self.conn.lock();
        if !conn.is_autocommit() || conn.execute_batch("BEGIN IMMEDIATE").is_err() {
            return (f(), true);
        }
        // Roll back the outer transaction if `f` panics; an open BEGIN on the
        // shared connection would make later writes vanish into an uncommitted tx.
        struct RollbackOnDrop<'a> {
            db: &'a Db,
            conn: &'a Connection,
        }
        impl Drop for RollbackOnDrop<'_> {
            fn drop(&mut self) {
                if !self.conn.is_autocommit() {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    // Discarded writes may have changed the in-memory slots.
                    self.db.resync_active_player_counts(self.conn);
                }
            }
        }
        let _txn = RollbackOnDrop {
            db: self,
            conn: &conn,
        };
        let result = f();
        #[cfg(test)]
        let commit = if self
            .fail_next_batch_commit
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            Err(rusqlite::Error::ExecuteReturnedResults)
        } else {
            conn.execute_batch("COMMIT")
        };
        #[cfg(not(test))]
        let commit = conn.execute_batch("COMMIT");
        if let Err(e) = commit {
            crate::log_error!("DB batch commit failed, rolling back the whole group: {e}");
            let _ = conn.execute_batch("ROLLBACK");
            self.resync_active_player_counts(&conn);
            return (result, false);
        }
        (result, true)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_batch_commit(&self) {
        self.fail_next_batch_commit
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Rebuild `active_player_counts` from the `players` table.
    ///
    /// Publish only a complete rebuild; a partial map would break the per-key cap.
    fn resync_active_player_counts(&self, conn: &Connection) {
        let mut next = HashMap::new();
        let mut stmt = match conn
            .prepare("SELECT viewer_id, COUNT(*) FROM players WHERE active=1 GROUP BY viewer_id")
        {
            Ok(stmt) => stmt,
            Err(e) => {
                crate::log_error!("player count resync prepare failed: {e}");
                return;
            }
        };
        let rows = match stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        }) {
            Ok(rows) => rows,
            Err(e) => {
                crate::log_error!("player count resync query failed: {e}");
                return;
            }
        };
        for row in rows {
            match row {
                Ok((viewer_id, n)) => {
                    next.insert(viewer_id, n.max(0) as usize);
                }
                Err(e) => {
                    crate::log_error!("player count resync row failed: {e}");
                    return;
                }
            }
        }
        // Publish under the active-counts lock so a concurrent reservation
        // either lands before the merge or waits for the new map (lock order).
        let mut counts = self.active_player_counts.lock();
        for (viewer_id, n) in self.unpersisted_player_counts.lock().iter() {
            *next.entry(viewer_id.clone()).or_insert(0) += n;
        }
        *counts = next;
    }

    /// Atomically insert an active publisher only when the stream has none.
    pub fn publisher_try_acquire(&self, p: &Publisher) -> bool {
        let Ok(bytes_in) = i64::try_from(p.bytes_in) else {
            crate::log_error!(
                "publisher_try_acquire: bytes_in {} overflows i64",
                p.bytes_in
            );
            return false;
        };
        let conn = self.conn.lock();
        let tx = match DbTx::begin(&conn) {
            Ok(tx) => tx,
            Err(e) => {
                crate::log_error!("publisher_try_acquire: begin tx failed: {e}");
                return false;
            }
        };
        let active: i64 = match tx
            .prepare_cached("SELECT COUNT(*) FROM publishers WHERE stream_id=? AND active=1")
            .and_then(|mut stmt| stmt.query_row(params![p.stream_id], |row| row.get(0)))
        {
            Ok(count) => count,
            Err(e) => {
                crate::log_error!("publisher_try_acquire: count query failed: {e}");
                return false;
            }
        };
        if active > 0 {
            return false;
        }
        let inserted = tx
            .prepare_cached(
                "INSERT INTO publishers \
                 (id,stream_id,app,stream_name,video_codec,audio_codec,video_width,video_height,fps,audio_sample_rate,audio_channels,bytes_in,bitrate_kbps,rtt_ms,connected_at,active) \
                 SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1 \
                 WHERE EXISTS (SELECT 1 FROM streams WHERE id=? AND enabled=1 AND pending_delete=0)",
            )
            .and_then(|mut stmt| stmt.execute(params![
                    p.id,
                    p.stream_id,
                    p.app,
                    p.stream_name,
                    p.video_codec,
                    p.audio_codec,
                    p.video_width,
                    p.video_height,
                    p.fps,
                    p.audio_sample_rate,
                    p.audio_channels,
                    bytes_in,
                    p.bitrate_kbps,
                    p.rtt_ms,
                    p.connected_at,
                    p.stream_id
                ]));
        match inserted {
            Ok(1) => {}
            Ok(_) => {
                // INSERT ... SELECT matched no parent row: the stream is
                // disabled, mid-delete, or gone. This is not a successful
                // insert even though SQLite reports no error.
                return false;
            }
            Err(e) => {
                // Do not let a storage fault masquerade as "stream already has an
                // active publisher": callers map false to that user-facing error.
                crate::log_error!("publisher_try_acquire: insert failed: {e}");
                return false;
            }
        }
        match tx.commit() {
            Ok(()) => true,
            Err(e) => {
                crate::log_error!("publisher_try_acquire: commit failed: {e}");
                false
            }
        }
    }

    pub fn publisher_update(&self, id: &str, p: &Publisher) -> bool {
        let Ok(bytes_in) = i64::try_from(p.bytes_in) else {
            crate::log_error!("publisher_update: bytes_in {} overflows i64", p.bytes_in);
            return false;
        };
        let conn = self.conn.lock();
        // This full-row write supersedes any queued stats for the row.
        self.pending_stats.lock().publishers.remove(id);
        if p.active {
            // Only re-verify the single-active-publisher invariant on a real
            // transition into (or across) an active slot. A row that is
            // already active on the same stream and merely being refreshed
            // by a periodic stats flush was already checked when it became
            // active, so re-running the indexed COUNT(*) scan below on every
            // flush would add unnecessary DB-mutex contention under high
            // connection churn.
            let current: Option<(bool, String)> = conn
                .query_row(
                    "SELECT active, stream_id FROM publishers WHERE id=?",
                    params![id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .ok();
            let is_transition =
                !matches!(&current, Some((true, stream_id)) if *stream_id == p.stream_id);
            if is_transition {
                let other_active: i64 = match conn.query_row(
                    "SELECT COUNT(*) FROM publishers WHERE stream_id=? AND active=1 AND id!=?",
                    params![p.stream_id, id],
                    |row| row.get(0),
                ) {
                    Ok(count) => count,
                    Err(e) => {
                        crate::log_error!(
                            "publisher_update: active-slot check failed for {id}: {e}"
                        );
                        return false;
                    }
                };
                if other_active > 0 {
                    crate::log_warn!(
                        "publisher_update: rejected reactivation of {id} — stream '{}' already has an active publisher",
                        p.stream_id
                    );
                    return false;
                }
            }
        }
        match conn.execute(
            "UPDATE publishers SET stream_id=?,app=?,stream_name=?,\
             video_codec=?,audio_codec=?,video_width=?,video_height=?,fps=?,\
             audio_sample_rate=?,audio_channels=?,\
             bytes_in=?,bitrate_kbps=?,rtt_ms=?,active=? WHERE id=?",
            params![
                p.stream_id,
                p.app,
                p.stream_name,
                p.video_codec,
                p.audio_codec,
                p.video_width,
                p.video_height,
                p.fps,
                p.audio_sample_rate,
                p.audio_channels,
                bytes_in,
                p.bitrate_kbps,
                p.rtt_ms,
                p.active,
                id
            ],
        ) {
            Ok(rows) if rows > 0 => true,
            Ok(_) => {
                crate::log_warn!("publisher_update: no row updated for id={id}");
                false
            }
            Err(e) => {
                crate::log_error!("publisher_update error for {id}: {e}");
                false
            }
        }
    }

    /// Periodic stats/RTT flush for an already-active publisher.
    ///
    /// Unlike [`Self::publisher_update`], this never writes `active`. The RTMP
    /// poll thread clones ConnState under the conns lock, drops it, then
    /// persists — a concurrent `release_publisher` (cluster force-unpublish /
    /// delete-drain) can deactivate the row in that window. Writing `active`
    /// from the stale clone would resurrect a ghost active slot; restricting
    /// the UPDATE to `WHERE id=? AND active=1` makes the late flush a no-op.
    pub fn publisher_update_stats(&self, id: &str, p: &Publisher) -> bool {
        let conn = self.conn.lock();
        Self::write_publisher_stats(&conn, id, p).is_ok_and(|rows| rows > 0)
    }

    /// Rows affected: `0` is the documented `AND active=1` no-op (the row was
    /// released or removed after the stats were queued), `Err` is a failed
    /// write that must not be committed. Reported separately so a queued
    /// flush can tell the two apart and keep a dequeued row.
    fn write_publisher_stats(
        conn: &Connection,
        id: &str,
        p: &Publisher,
    ) -> rusqlite::Result<usize> {
        let Ok(bytes_in) = i64::try_from(p.bytes_in) else {
            crate::log_error!(
                "publisher_update_stats: bytes_in {} overflows i64",
                p.bytes_in
            );
            // Permanent for this row, so it is dropped like a no-op rather than
            // re-queued for every later flush.
            return Ok(0);
        };
        let rows = conn
            .prepare_cached(
                "UPDATE publishers SET \
             video_codec=?,audio_codec=?,video_width=?,video_height=?,fps=?,\
             audio_sample_rate=?,audio_channels=?,\
             bytes_in=?,bitrate_kbps=?,rtt_ms=? WHERE id=? AND active=1",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![
                    p.video_codec,
                    p.audio_codec,
                    p.video_width,
                    p.video_height,
                    p.fps,
                    p.audio_sample_rate,
                    p.audio_channels,
                    bytes_in,
                    p.bitrate_kbps,
                    p.rtt_ms,
                    id
                ])
            });
        rows.inspect_err(|e| crate::log_error!("publisher_update_stats error for {id}: {e}"))
    }

    /// True when any publishers row with this id still exists (active or not).
    /// Lets callers distinguish a vanished row from a failed update — see
    /// [`Self::player_exists`] and `DbRtmpBridge::retry_pending_deactivations`.
    pub fn publisher_exists(&self, id: &str) -> bool {
        let conn = self.conn.lock();
        match conn.query_row(
            "SELECT 1 FROM publishers WHERE id=? LIMIT 1",
            params![id],
            |_| Ok(()),
        ) {
            Ok(()) => true,
            Err(rusqlite::Error::QueryReturnedNoRows) => false,
            Err(e) => {
                crate::log_error!("publisher_exists failed: {e}");
                // Fail closed: treat as present so a failed release keeps
                // retrying until the DB is readable again.
                true
            }
        }
    }

    /// Queue a stats-only update for publisher `id` (same semantics as
    /// [`Self::publisher_update_stats`]) to be written by the next
    /// [`Self::flush_pending_stats`], without touching SQLite or the
    /// connection lock. For the RTMP poll threads, which must not block on
    /// a per-connection SQLite transaction every second.
    pub fn queue_publisher_stats(&self, id: &str, p: &Publisher) {
        self.pending_stats
            .lock()
            .publishers
            .insert(id.to_string(), p.clone());
    }

    /// Player counterpart of [`Self::queue_publisher_stats`].
    pub fn queue_player_stats(&self, id: &str, p: &Player) {
        self.pending_stats
            .lock()
            .players
            .insert(id.to_string(), p.clone());
    }

    /// Write every queued stats update in a single transaction. Each row
    /// keeps the `WHERE id=? AND active=1` guard, and a full-row
    /// `publisher_update`/`player_update` drops any queued stats for its row
    /// under the same `conn` lock, so a late flush can neither resurrect a
    /// released row nor carry a previous session's numbers into a
    /// reactivated one. Returns the number of queued rows processed; `0` is
    /// returned when nothing was queued and when a flush failed — a failed
    /// flush re-queues its rows for the next tick rather than dropping them.
    pub fn flush_pending_stats(&self) -> usize {
        let conn = self.conn.lock();
        let pending = std::mem::take(&mut *self.pending_stats.lock());
        if pending.is_empty() {
            return 0;
        }
        let count = pending.publishers.len() + pending.players.len();
        let tx = match DbTx::begin(&conn) {
            Ok(tx) => tx,
            Err(e) => {
                crate::log_error!(
                    "flush_pending_stats: begin failed for {count} row(s), re-queued: {e}"
                );
                self.requeue_pending_stats(pending);
                return 0;
            }
        };
        // A write that failed must not be committed: `tx` drops below, rolling
        // the partial transaction back, and every drained row is re-queued. A
        // 0-row UPDATE is the `AND active=1` no-op (the row was released or
        // removed after it was queued), not a failure, so it commits as before.
        let writes = pending
            .publishers
            .iter()
            .map(|(id, p)| Self::write_publisher_stats(&tx, id, p))
            .chain(
                pending
                    .players
                    .iter()
                    .map(|(id, p)| Self::write_player_stats(&tx, id, p)),
            )
            .collect::<rusqlite::Result<Vec<usize>>>();
        if let Err(e) = writes {
            crate::log_error!(
                "flush_pending_stats: write failed for {count} row(s), re-queued: {e}"
            );
            self.requeue_pending_stats(pending);
            return 0;
        }
        if let Err(e) = tx.commit() {
            crate::log_error!(
                "flush_pending_stats: commit failed for {count} row(s), re-queued: {e}"
            );
            self.requeue_pending_stats(pending);
            return 0;
        }
        count
    }

    /// Put rows drained by a failed [`Self::flush_pending_stats`] back into the
    /// queue. A row queued while the transaction was failing is newer and wins,
    /// matching the "latest queue per row wins" contract of
    /// [`Self::queue_publisher_stats`]. Called with `conn` held, so the
    /// documented `conn`-before-`pending_stats` lock order still holds.
    fn requeue_pending_stats(&self, pending: PendingStats) {
        let mut queued = self.pending_stats.lock();
        for (id, p) in pending.publishers {
            queued.publishers.entry(id).or_insert(p);
        }
        for (id, p) in pending.players {
            queued.players.entry(id).or_insert(p);
        }
    }

    #[allow(dead_code)]
    pub fn publisher_remove(&self, id: &str) -> bool {
        let conn = self.conn.lock();
        conn.execute("DELETE FROM publishers WHERE id=?", params![id])
            .is_ok()
    }

    fn load_publisher_row(row: &rusqlite::Row) -> rusqlite::Result<Publisher> {
        Ok(Publisher {
            id: row.get(0)?,
            stream_id: row.get(1)?,
            app: row.get(2)?,
            stream_name: row.get(3)?,
            video_codec: row.get(4)?,
            audio_codec: row.get(5)?,
            video_width: row.get(6)?,
            video_height: row.get(7)?,
            fps: row.get(8)?,
            audio_sample_rate: row.get(9)?,
            audio_channels: row.get(10)?,
            bytes_in: u64::try_from(row.get::<_, i64>(11)?).map_err(|_| {
                rusqlite::Error::FromSqlConversionFailure(
                    11,
                    rusqlite::types::Type::Integer,
                    "negative bytes_in".into(),
                )
            })?,
            bitrate_kbps: row.get(12)?,
            rtt_ms: row.get(13)?,
            connected_at: row.get(14)?,
            active: row.get(15)?,
        })
    }

    const PUBLISHER_COLS: &'static str = "id,stream_id,app,stream_name,video_codec,audio_codec,video_width,video_height,fps,audio_sample_rate,audio_channels,bytes_in,bitrate_kbps,rtt_ms,connected_at,active";

    /// Infallible wrapper around [`Self::publisher_list_checked`] for callers
    /// that treat a DB error as "no publishers". Prefer the checked variant
    /// when an empty list must not be confused with a failed lookup.
    pub fn publisher_list(&self, stream_id: Option<&str>) -> Vec<Publisher> {
        match self.publisher_list_checked(stream_id) {
            DbLookup::Ok(list) => list,
            DbLookup::Missing | DbLookup::Failed => Vec::new(),
        }
    }

    /// Fallible variant of [`Self::publisher_list`]: `Failed` on any
    /// prepare/query/row-decode error so callers can fail safe instead of
    /// treating an empty list as "no publisher". Never `Missing` — no rows
    /// is `Ok(vec![])`.
    pub fn publisher_list_checked(&self, stream_id: Option<&str>) -> DbLookup<Vec<Publisher>> {
        match Self::select_publishers(&self.conn.lock(), stream_id) {
            Ok(publishers) => DbLookup::Ok(publishers),
            Err(e) => {
                crate::log_error!("publisher_list_checked: {e}");
                DbLookup::Failed
            }
        }
    }

    fn select_publishers(
        conn: &Connection,
        stream_id: Option<&str>,
    ) -> rusqlite::Result<Vec<Publisher>> {
        let by_stream = stream_id.map_or("", |_| " AND stream_id=?");
        conn.prepare_cached(&format!(
            "SELECT {} FROM publishers WHERE active=1{by_stream}",
            Self::PUBLISHER_COLS
        ))?
        .query_map(
            rusqlite::params_from_iter(stream_id),
            Self::load_publisher_row,
        )?
        .collect()
    }

    /// [`Self::stream_get`] for a statistics answer, without waiting for writers.
    pub fn stats_stream_get(&self, id: &str) -> DbLookup<Stream> {
        let sql = format!("SELECT {} FROM streams WHERE id=?", Self::STREAM_COLS);
        map_optional(self.read(|conn| {
            conn.prepare_cached(&sql)?
                .query_row(params![id], Self::load_stream_row)
        }))
    }

    /// Active publisher rows of one stream for a statistics answer, without
    /// waiting for writers. Empty when the read fails, like
    /// [`Self::publisher_list`].
    pub fn stats_publishers(&self, stream_id: &str) -> Vec<Publisher> {
        self.read(|conn| Self::select_publishers(conn, Some(stream_id)))
            .unwrap_or_else(|e| {
                crate::log_error!("stats_publishers: {e}");
                Vec::new()
            })
    }

    /// Active publisher and player rows, of one stream or of all, as of the
    /// same moment. See [`Self::stats_publishers`].
    pub fn stats_sessions(&self, stream_id: Option<&str>) -> (Vec<Publisher>, Vec<Player>) {
        self.read(|conn| {
            Ok((
                Self::select_publishers(conn, stream_id)?,
                Self::select_players(conn, stream_id)?,
            ))
        })
        .unwrap_or_else(|e| {
            crate::log_error!("stats_sessions: {e}");
            (Vec::new(), Vec::new())
        })
    }

    pub fn publisher_list_all(&self) -> Vec<Publisher> {
        self.publisher_list(None)
    }

    // ==================== PLAYERS (active RTMP viewer sessions) ====================

    /// Atomically insert a player session when the play key is below its connection cap.
    pub fn player_try_acquire(&self, p: &Player) -> bool {
        if p.viewer_id.is_empty() {
            crate::log_error!("player_try_acquire: missing viewer_id");
            return false;
        }
        let Ok(bytes_out) = i64::try_from(p.bytes_out) else {
            crate::log_error!(
                "player_try_acquire: bytes_out {} overflows i64",
                p.bytes_out
            );
            return false;
        };
        let conn = self.conn.lock();
        // In-memory cap check (see `active_player_counts`) instead of a
        // `SELECT COUNT(*)`. The slot is taken in the same step as the check,
        // so neither a concurrent `player_try_acquire` nor a
        // `player_reserve` from an RTMP thread (which doesn't hold `conn`)
        // can claim it in between; it's handed back if the insert fails.
        if !self.player_count_try_incr(&p.viewer_id) {
            return false;
        }
        let inserted = Self::insert_active_player(&conn, p, bytes_out);
        if !inserted {
            self.player_count_decr(&p.viewer_id);
        }
        inserted
    }

    /// Takes one of `viewer_id`'s [`MAX_CONNECTIONS_PER_PLAY_KEY`] slots in
    /// `active_player_counts` if one is free.
    fn player_count_try_incr(&self, viewer_id: &str) -> bool {
        Self::try_incr_count(&mut self.active_player_counts.lock(), viewer_id)
    }

    fn try_incr_count(counts: &mut HashMap<String, usize>, viewer_id: &str) -> bool {
        let count = counts.entry(viewer_id.to_string()).or_insert(0);
        if *count >= MAX_CONNECTIONS_PER_PLAY_KEY {
            if *count == 0 {
                counts.remove(viewer_id);
            }
            return false;
        }
        *count += 1;
        true
    }

    /// Claims a player slot for `viewer_id` without writing its `players`
    /// row, so an RTMP thread can admit a viewer without waiting on SQLite.
    /// The row must follow through [`Self::player_insert_reserved`]; until
    /// then the slot counts against the cap like any active session.
    pub fn player_reserve(&self, viewer_id: &str) -> bool {
        if viewer_id.is_empty() {
            return false;
        }
        // Both maps change under `active_player_counts` (lock order:
        // active before unpersisted) so a concurrent
        // `resync_active_player_counts` sees the reservation in both or
        // neither.
        let mut counts = self.active_player_counts.lock();
        if !Self::try_incr_count(&mut counts, viewer_id) {
            return false;
        }
        *self
            .unpersisted_player_counts
            .lock()
            .entry(viewer_id.to_string())
            .or_insert(0) += 1;
        true
    }

    /// Writes the active `players` row for a slot taken by
    /// [`Self::player_reserve`]. On failure the slot is released and the
    /// caller must drop the session it admitted.
    pub fn player_insert_reserved(&self, p: &Player) -> bool {
        // Hold the connection until the reservation is settled, so a
        // resync (which runs under it) never counts the new row and its
        // pending reservation together.
        let conn = self.conn.lock();
        let inserted = match i64::try_from(p.bytes_out) {
            Ok(bytes_out) => Self::insert_active_player(&conn, p, bytes_out),
            Err(_) => false,
        };
        let mut counts = self.active_player_counts.lock();
        self.player_unreserve(&p.viewer_id);
        if !inserted {
            Self::decr_count(&mut counts, &p.viewer_id);
        }
        inserted
    }

    /// Marks one reservation for `viewer_id` as no longer pending.
    fn player_unreserve(&self, viewer_id: &str) {
        Self::decr_count(&mut self.unpersisted_player_counts.lock(), viewer_id);
    }

    /// Releases a slot taken by [`Self::player_reserve`] whose row will
    /// never be written.
    pub fn player_cancel_reservation(&self, viewer_id: &str) {
        let mut counts = self.active_player_counts.lock();
        self.player_unreserve(viewer_id);
        Self::decr_count(&mut counts, viewer_id);
    }

    fn insert_active_player(conn: &Connection, p: &Player, bytes_out: i64) -> bool {
        let tx = match DbTx::begin(conn) {
            Ok(tx) => tx,
            Err(e) => {
                crate::log_error!("player insert: begin tx failed: {e}");
                return false;
            }
        };
        let inserted = tx
            .prepare_cached(
                "INSERT INTO players \
                 (id,stream_id,viewer_id,app,stream_name,bytes_out,bitrate_kbps,rtt_ms,connected_at,active) \
                 SELECT ?,?,?,?,?,?,?,?,?,1 \
                 WHERE EXISTS (SELECT 1 FROM streams WHERE id=? AND enabled=1 AND pending_delete=0)",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![
                    p.id,
                    p.stream_id,
                    p.viewer_id,
                    p.app,
                    p.stream_name,
                    bytes_out,
                    p.bitrate_kbps,
                    p.rtt_ms,
                    p.connected_at,
                    p.stream_id
                ])
            });
        match inserted {
            Ok(1) => {}
            Ok(_) => {
                return false;
            }
            Err(e) => {
                // A failed INSERT is a storage fault, not "connection limit
                // reached"; log it so the caller's message is not the only signal.
                crate::log_error!("player insert: insert failed: {e}");
                return false;
            }
        }
        match tx.commit() {
            Ok(()) => true,
            Err(e) => {
                crate::log_error!("player insert: commit failed: {e}");
                false
            }
        }
    }

    #[allow(dead_code)]
    pub fn player_add(&self, p: &Player) -> bool {
        self.player_try_acquire(p)
    }

    pub fn player_update(&self, id: &str, p: &Player) -> bool {
        let Ok(bytes_out) = i64::try_from(p.bytes_out) else {
            crate::log_error!("player_update: bytes_out {} overflows i64", p.bytes_out);
            return false;
        };
        let conn = self.conn.lock();
        // This full-row write supersedes any queued stats for the row.
        self.pending_stats.lock().players.remove(id);
        // Read the row's current (active, viewer_id) unconditionally — both
        // the cap re-check below (only for a transition into active) and
        // the in-memory counter sync after the write (for every active
        // transition, in either direction) need it.
        let current: Option<(bool, String)> = match conn.query_row(
            "SELECT active, viewer_id FROM players WHERE id=?",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ) {
            Ok(row) => Some(row),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => {
                // A read fault must fail closed, not look like an inactive row.
                crate::log_error!("player_update read error for {id}: {e}");
                return false;
            }
        };
        let mut reserved_slot = false;
        if p.active {
            if p.viewer_id.is_empty() {
                crate::log_error!("player_update: missing viewer_id for {id}");
                return false;
            }
            // Only re-verify the per-viewer connection cap on a real
            // transition into (or across) an active slot — see the matching
            // comment in `publisher_update`. `is_transition` is false only
            // when the row is already active under this same viewer_id, in
            // which case it's already counted in `active_player_counts` and
            // must not be double-checked against its own contribution.
            let is_transition =
                !matches!(&current, Some((true, viewer_id)) if *viewer_id == p.viewer_id);
            // Take the slot atomically (same as player_try_acquire) so a
            // concurrent player_reserve cannot claim the last slot between a
            // read-check and the later incr after UPDATE.
            if is_transition && !self.player_count_try_incr(&p.viewer_id) {
                crate::log_warn!(
                    "player_update: rejected reactivation of {id} — viewer '{}' is at the connection cap",
                    p.viewer_id
                );
                return false;
            }
            if is_transition {
                reserved_slot = true;
            }
        }
        let updated = match conn.execute(
            "UPDATE players SET stream_id=?,viewer_id=?,app=?,stream_name=?,\
             bytes_out=?,bitrate_kbps=?,rtt_ms=?,active=? WHERE id=?",
            params![
                p.stream_id,
                p.viewer_id,
                p.app,
                p.stream_name,
                bytes_out,
                p.bitrate_kbps,
                p.rtt_ms,
                p.active,
                id
            ],
        ) {
            Ok(rows) if rows > 0 => true,
            Ok(_) => {
                crate::log_warn!("player_update: no row updated for id={id}");
                false
            }
            Err(e) => {
                crate::log_error!("player_update error for {id}: {e}");
                false
            }
        };
        if updated {
            let was_active_viewer =
                current.and_then(|(active, viewer_id)| active.then_some(viewer_id));
            match (was_active_viewer, p.active) {
                (None, true) => {
                    // Slot already taken via player_count_try_incr.
                }
                (Some(old_viewer_id), false) => self.player_count_decr(&old_viewer_id),
                (Some(old_viewer_id), true) if old_viewer_id != p.viewer_id => {
                    self.player_count_decr(&old_viewer_id);
                    // New viewer slot already taken via player_count_try_incr.
                }
                _ => {}
            }
        } else if reserved_slot {
            self.player_count_decr(&p.viewer_id);
        }
        updated
    }

    /// True when any players row with this id still exists (active or not).
    /// Lets callers distinguish a vanished row from a failed update and treat
    /// the slot as already released — see `HlsSessionRegistry::deactivate`.
    pub fn player_exists(&self, id: &str) -> bool {
        let conn = self.conn.lock();
        match conn.query_row(
            "SELECT 1 FROM players WHERE id=? LIMIT 1",
            params![id],
            |_| Ok(()),
        ) {
            Ok(()) => true,
            Err(rusqlite::Error::QueryReturnedNoRows) => false,
            Err(e) => {
                crate::log_error!("player_exists failed: {e}");
                // Fail closed: treat as present so a failed release keeps
                // retrying until the DB is readable again.
                true
            }
        }
    }

    /// Periodic stats/RTT flush for an already-active player.
    ///
    /// See [`Self::publisher_update_stats`]: never writes `active`, and only
    /// touches rows that are still `active=1`, so a stale ConnState clone
    /// cannot resurrect a deactivated player after `release_player`.
    pub fn player_update_stats(&self, id: &str, p: &Player) -> bool {
        let conn = self.conn.lock();
        Self::write_player_stats(&conn, id, p).is_ok_and(|rows| rows > 0)
    }

    /// Rows affected; see [`Self::write_publisher_stats`].
    fn write_player_stats(conn: &Connection, id: &str, p: &Player) -> rusqlite::Result<usize> {
        let Ok(bytes_out) = i64::try_from(p.bytes_out) else {
            crate::log_error!(
                "player_update_stats: bytes_out {} overflows i64",
                p.bytes_out
            );
            return Ok(0);
        };
        let rows = conn
            .prepare_cached(
                "UPDATE players SET bytes_out=?,bitrate_kbps=?,rtt_ms=? \
             WHERE id=? AND active=1",
            )
            .and_then(|mut stmt| stmt.execute(params![bytes_out, p.bitrate_kbps, p.rtt_ms, id]));
        rows.inspect_err(|e| crate::log_error!("player_update_stats error for {id}: {e}"))
    }

    #[allow(dead_code)]
    pub fn player_remove(&self, id: &str) -> bool {
        let conn = self.conn.lock();
        conn.execute("DELETE FROM players WHERE id=?", params![id])
            .is_ok()
    }

    fn load_player_row(row: &rusqlite::Row) -> rusqlite::Result<Player> {
        Ok(Player {
            id: row.get(0)?,
            stream_id: row.get(1)?,
            viewer_id: row.get(2)?,
            app: row.get(3)?,
            stream_name: row.get(4)?,
            bytes_out: u64::try_from(row.get::<_, i64>(5)?).map_err(|_| {
                rusqlite::Error::FromSqlConversionFailure(
                    5,
                    rusqlite::types::Type::Integer,
                    "negative bytes_out".into(),
                )
            })?,
            bitrate_kbps: row.get(6)?,
            rtt_ms: row.get(7)?,
            connected_at: row.get(8)?,
            active: row.get(9)?,
        })
    }

    const PLAYER_COLS: &'static str =
        "id,stream_id,viewer_id,app,stream_name,bytes_out,bitrate_kbps,rtt_ms,connected_at,active";

    pub fn player_list(&self, stream_id: Option<&str>) -> Vec<Player> {
        Self::select_players(&self.conn.lock(), stream_id).unwrap_or_else(|e| {
            crate::log_error!("player_list: {e}");
            Vec::new()
        })
    }

    /// Skips rows that cannot be decoded.
    fn select_players(conn: &Connection, stream_id: Option<&str>) -> rusqlite::Result<Vec<Player>> {
        let by_stream = stream_id.map_or("", |_| " AND stream_id=?");
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {} FROM players WHERE active=1{by_stream}",
            Self::PLAYER_COLS
        ))?;
        let rows = stmt.query_map(rusqlite::params_from_iter(stream_id), Self::load_player_row)?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn player_list_all(&self) -> Vec<Player> {
        self.player_list(None)
    }

    /// Count the durable active publisher and player rows for one stream.
    ///
    /// Used by the stream-delete drain: a publish/play authorization can
    /// insert its row before the RTMP shard installs the in-memory role, so
    /// counting only `DbRtmpBridge` connection state would finalize the
    /// delete in that window and leave the authorized session pointing at a
    /// deleted stream. Errors are surfaced so the caller can fail closed
    /// instead of treating an unreadable table as "no sessions".
    pub fn active_session_count_for_stream(&self, stream_id: &str) -> Result<usize, String> {
        let conn = self.conn.lock();
        let publishers: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM publishers WHERE stream_id=? AND active=1",
                params![stream_id],
                |row| row.get(0),
            )
            .map_err(|e| format!("active_session_count_for_stream publishers: {e}"))?;
        let players: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM players WHERE stream_id=? AND active=1",
                params![stream_id],
                |row| row.get(0),
            )
            .map_err(|e| format!("active_session_count_for_stream players: {e}"))?;
        Ok(usize::try_from(publishers.saturating_add(players)).unwrap_or(usize::MAX))
    }

    /// Active player sessions for a configured viewer (play-key row), from
    /// the in-memory counter rather than a DB query — see
    /// `active_player_counts`.
    pub fn player_active_count_for_viewer(&self, viewer_id: &str) -> u64 {
        self.active_player_counts
            .lock()
            .get(viewer_id)
            .copied()
            .unwrap_or(0) as u64
    }

    // ==================== STATS SAMPLES ====================

    #[allow(dead_code)]
    pub fn stat_add(&self, s: &StatSample) -> bool {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO stats_samples \
             (stream_id,bitrate_in_kbps,fps,width,height,video_codec,audio_codec,player_count,ts) \
             VALUES (?,?,?,?,?,?,?,?,?)",
            params![
                s.stream_id,
                s.bitrate_in_kbps,
                s.fps,
                s.width,
                s.height,
                s.video_codec,
                s.audio_codec,
                s.player_count,
                s.ts
            ],
        )
        .is_ok()
    }

    #[allow(dead_code)]
    pub fn stat_recent(&self, stream_id: &str, limit: i64) -> Vec<StatSample> {
        let conn = self.conn.lock();
        let mut stmt = match conn.prepare(
            "SELECT stream_id,bitrate_in_kbps,fps,width,height,video_codec,audio_codec,player_count,ts \
             FROM stats_samples WHERE stream_id=? ORDER BY ts DESC LIMIT ?",
        ) {
            Ok(s) => s,
            Err(e) => {
                crate::log_error!("stat_recent: prepare failed: {e}");
                return Vec::new();
            }
        };
        stmt.query_map(params![stream_id, limit], |row| {
            Ok(StatSample {
                stream_id: row.get(0)?,
                bitrate_in_kbps: row.get(1)?,
                fps: row.get(2)?,
                width: row.get(3)?,
                height: row.get(4)?,
                video_codec: row.get(5)?,
                audio_codec: row.get(6)?,
                player_count: row.get(7)?,
                ts: row.get(8)?,
            })
        })
        .map(|rows| rows.filter_map(|r| r.ok()).collect())
        .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats_db() -> (tempfile::TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("stats.db").to_str().unwrap()).unwrap();
        for id in ["a", "b"] {
            db.stream_add(&Stream {
                id: id.to_string(),
                name: id.to_string(),
                app: "live".to_string(),
                publish_key: format!("pub_{id}_key_with_sufficient_length_here"),
                play_key: format!("play_{id}_key_with_sufficient_length_here"),
                stats_key: format!("st_{id}_key_with_sufficient_length_here"),
                enabled: true,
                created_at: now_ts(),
            })
            .unwrap();
        }
        (dir, db)
    }

    fn live_publisher(stream_id: &str) -> Publisher {
        Publisher {
            id: format!("session_{stream_id}"),
            stream_id: stream_id.to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }
    }

    #[test]
    fn stats_reads_neither_wait_for_a_writer_nor_see_its_open_transaction() {
        let (_dir, db) = stats_db();
        assert!(db.publisher_try_acquire(&live_publisher("a")));
        let db = &db;
        // Around the batch: a reader blocked by it can only be joined once the
        // batch has ended.
        std::thread::scope(|scope| {
            let sessions = || {
                let (tx, rx) = std::sync::mpsc::channel();
                scope.spawn(move || {
                    let key = "st_a_key_with_sufficient_length_here";
                    assert!(matches!(db.stream_find_by_stats_key(key), DbLookup::Ok(_)));
                    assert!(matches!(db.stats_stream_get("a"), DbLookup::Ok(_)));
                    assert!(matches!(db.stats_stream_get("none"), DbLookup::Missing));
                    assert_eq!(db.stats_publishers("a").len(), 1);
                    let _ = tx.send(db.stats_sessions(None).0.len());
                });
                rx.recv_timeout(std::time::Duration::from_secs(10))
            };

            let (open, committed) = db.batch(|| {
                assert!(db.publisher_try_acquire(&live_publisher("b")));
                sessions()
            });
            assert!(committed);
            assert_eq!(open, Ok(1), "the uncommitted publisher must not show");
            assert_eq!(sessions(), Ok(2));
        });
    }

    #[test]
    fn stats_readers_are_reused_and_an_in_memory_database_does_without() {
        let (_dir, db) = stats_db();
        for _ in 0..50 {
            assert!(db.stats_publishers("a").is_empty());
            // "No rows" must not cost the connection either.
            assert!(matches!(db.stats_stream_get("none"), DbLookup::Missing));
        }
        assert_eq!(db.readers.idle.lock().len(), 1);

        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        db.stats_sessions(Some("a"));
                    }
                });
            }
        });
        assert!(db.readers.idle.lock().len() <= 8);

        let memory = Db::open(":memory:").unwrap();
        assert!(matches!(memory.stats_stream_get("a"), DbLookup::Missing));
        assert!(memory.readers.idle.lock().is_empty());
    }

    #[test]
    fn stats_queries_only_visit_live_sessions_of_the_stream() {
        let (_dir, db) = stats_db();
        for (table, index) in [
            ("publishers", "idx_pub_live"),
            ("players", "idx_player_live"),
        ] {
            let plan: String = db.with_conn(|conn| {
                conn.query_row(
                    &format!(
                        "EXPLAIN QUERY PLAN SELECT * FROM {table} WHERE active=1 AND stream_id=?"
                    ),
                    ["a"],
                    |row| row.get(3),
                )
                .unwrap()
            });
            assert!(plan.contains(index), "{plan}");
        }
    }

    #[test]
    fn durable_commits_upgrade_synchronous_from_normal_to_full() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("durable.db");
        let db = Db::open(path.to_str().unwrap()).unwrap();
        let synchronous = |db: &Db| {
            db.with_conn(|conn| {
                conn.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                    .unwrap()
            })
        };
        assert_eq!(synchronous(&db), 1, "default is WAL synchronous=NORMAL");
        db.require_durable_commits().unwrap();
        assert_eq!(
            synchronous(&db),
            2,
            "cluster mode must fsync votes and log entries before acknowledging"
        );
        // Re-applying is harmless and keeps an idempotent startup path.
        db.require_durable_commits().unwrap();
        assert_eq!(synchronous(&db), 2);

        // An in-memory database cannot honour the same contract.
        let memory = Db::open(":memory:").unwrap();
        let error = memory.require_durable_commits().unwrap_err();
        assert!(
            error.contains("file-backed database"),
            "unexpected error: {error}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn db_file_permissions_restricted() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("perms.db");
        let path_str = path.to_str().unwrap();
        let _db = Db::open(path_str).unwrap();

        let mode = std::fs::metadata(path_str).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "database must not be world-readable");
    }

    #[cfg(unix)]
    #[test]
    fn db_file_permissions_use_sqlite_resolved_path() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("resolved.db");
        let uri = format!("file:{}", path.to_str().unwrap());
        let _db = Db::open(&uri).unwrap();

        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "permissions must apply to the resolved on-disk file, not the URI text"
        );
    }

    #[test]
    fn open_creates_player_viewer_index_after_viewer_id_migration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pre-viewer-id.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE streams (
                  id TEXT PRIMARY KEY,
                  name TEXT NOT NULL DEFAULT '',
                  app TEXT NOT NULL DEFAULT 'live',
                  publish_key TEXT UNIQUE NOT NULL,
                  play_key TEXT UNIQUE NOT NULL,
                  stats_key TEXT UNIQUE NOT NULL,
                  enabled INTEGER NOT NULL DEFAULT 1,
                  created_at INTEGER NOT NULL
                );
                CREATE TABLE players (
                  id TEXT PRIMARY KEY,
                  stream_id TEXT NOT NULL,
                  app TEXT NOT NULL DEFAULT '',
                  stream_name TEXT NOT NULL DEFAULT '',
                  bytes_out INTEGER NOT NULL DEFAULT 0,
                  bitrate_kbps REAL NOT NULL DEFAULT 0,
                  rtt_ms REAL NOT NULL DEFAULT 0,
                  connected_at INTEGER NOT NULL,
                  active INTEGER NOT NULL DEFAULT 1
                );",
            )
            .unwrap();
        }
        let db = Db::open(path.to_str().unwrap()).expect("legacy db must migrate");
        let index_exists = db.with_conn(|conn| {
            conn.query_row(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_player_viewer'",
                [],
                |row| row.get::<_, i32>(0),
            )
        });
        assert_eq!(index_exists, Ok(1));
    }

    #[cfg(unix)]
    #[test]
    fn open_rejects_symlink_database_path() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.db");
        let link = dir.path().join("link.db");
        std::fs::write(&real, []).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();

        assert!(
            Db::open(link.to_str().unwrap()).is_err(),
            "symlink database path must be rejected"
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_rejects_symlink_database_file_uri() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real-uri.db");
        let link = dir.path().join("link-uri.db");
        std::fs::write(&real, []).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let uri = format!("file:{}", link.to_str().unwrap());

        assert!(
            Db::open(&uri).is_err(),
            "symlink database file URI must be rejected"
        );
    }

    #[test]
    fn open_allows_in_memory_file_uri() {
        let _db = Db::open("file:librtmp2-test?mode=memory&cache=shared").unwrap();
    }

    fn sample_stream(id: &str, pub_key: &str, play_key: &str, stats_key: &str) -> Stream {
        Stream {
            id: id.to_string(),
            name: format!("{id} name"),
            app: "live".to_string(),
            publish_key: crate::keygen::test_pad_access_key(pub_key),
            play_key: crate::keygen::test_pad_access_key(play_key),
            stats_key: crate::keygen::test_pad_access_key(stats_key),
            enabled: true,
            created_at: now_ts(),
        }
    }

    #[test]
    fn stream_list_checked_reports_read_failures() {
        let db = Db::open(":memory:").unwrap();
        db.conn.lock().execute_batch("DROP TABLE streams").unwrap();
        assert!(db.stream_list_checked().is_err());
        // The infallible reader still degrades to an empty list for callers
        // that cannot propagate the error.
        assert!(db.stream_list().is_empty());
    }

    #[test]
    fn publisher_try_acquire_rejects_second_slot() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "live_key_123",
            "play_key_456",
            "sts_key_789",
        ))
        .unwrap();

        let first = Publisher {
            id: "pub1".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        let second = Publisher {
            id: "pub2".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&first));
        assert!(!db.publisher_try_acquire(&second));
        assert_eq!(db.publisher_list(Some("stream1")).len(), 1);
    }

    #[test]
    fn batch_isolates_each_operation_and_commits_once() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "live_key_123",
            "play_key_456",
            "sts_key_789",
        ))
        .unwrap();
        db.stream_add(&sample_stream(
            "stream2",
            "live_key_abc",
            "play_key_def",
            "sts_key_ghi",
        ))
        .unwrap();
        let publisher = |id: &str, stream: &str| Publisher {
            id: id.to_string(),
            stream_id: stream.to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };

        let (results, committed) = db.batch(|| {
            vec![
                db.publisher_try_acquire(&publisher("p1", "stream1")),
                // Sees p1 from earlier in the same batch: rejected, and its
                // savepoint rolls back without touching p1.
                db.publisher_try_acquire(&publisher("p2", "stream1")),
                db.publisher_try_acquire(&publisher("p3", "stream2")),
            ]
        });
        assert!(committed);
        assert_eq!(results, vec![true, false, true]);
        assert_eq!(db.publisher_list(Some("stream1")).len(), 1);
        assert_eq!(db.publisher_list(Some("stream1"))[0].id, "p1");
        assert_eq!(db.publisher_list(Some("stream2")).len(), 1);
        // Back to autocommit afterwards: plain operations commit on their own.
        assert!(db.with_conn(|conn| conn.is_autocommit()));
    }

    #[test]
    fn db_tx_rolls_back_when_commit_fails() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(id INTEGER PRIMARY KEY,
                 parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
        )
        .unwrap();
        let tx = DbTx::begin(&conn).unwrap();
        // Deferred FK violation: only reported by COMMIT, which then fails
        // and leaves the transaction open.
        tx.execute("INSERT INTO child(id, parent_id) VALUES (1, 42)", [])
            .unwrap();
        assert!(tx.commit().is_err());
        // Rolled back on drop instead of staying inside the failed
        // transaction for whoever uses the connection next.
        assert!(conn.is_autocommit());
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM child", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    }

    #[test]
    fn panic_inside_batch_rolls_back_the_outer_transaction() {
        let db = Db::open(":memory:").unwrap();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.batch(|| panic!("simulated batch failure"));
        }));
        assert!(panicked.is_err());
        assert!(db.with_conn(|conn| conn.is_autocommit()));
        // The connection is reusable and still commits normally.
        db.stream_add(&sample_stream(
            "after_panic",
            "live_key_panic",
            "play_key_panic",
            "sts_key_panic",
        ))
        .unwrap();
        assert!(matches!(db.stream_get("after_panic"), DbLookup::Ok(_)));
        assert!(db.with_conn(|conn| conn.is_autocommit()));
    }

    #[test]
    fn panic_inside_batch_resyncs_player_counts() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("panic_players", "pub_pp", "pl_pp", "st_pp");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.batch(|| {
                assert!(db.player_try_acquire(&Player {
                    id: "panic_player".to_string(),
                    stream_id: "panic_players".to_string(),
                    viewer_id: viewer.id.clone(),
                    active: true,
                    connected_at: now_ts(),
                    ..Default::default()
                }));
                panic!("simulated batch failure");
            });
        }));
        assert!(panicked.is_err());
        assert!(
            db.player_list(Some("panic_players"))
                .iter()
                .all(|player| !player.active)
        );
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);
    }

    #[test]
    fn nested_batch_runs_inside_the_outer_transaction() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "live_key_123",
            "play_key_456",
            "sts_key_789",
        ))
        .unwrap();
        let p = Publisher {
            id: "p1".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        let ((inner, inner_committed), committed) =
            db.batch(|| db.batch(|| db.publisher_try_acquire(&p)));
        assert!(inner && inner_committed && committed);
        assert_eq!(db.publisher_list(Some("stream1")).len(), 1);
    }

    #[test]
    fn stream_crud_and_keys() {
        let db = Db::open(":memory:").unwrap();

        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        assert!(db.stream_add(&s).is_ok());
        assert_eq!(db.stream_add(&s), Err(StreamAddError::Duplicate));

        let DbLookup::Ok(got) = db.stream_get("stream1") else {
            panic!("stream not found");
        };
        assert_eq!(got.name, "stream1 name");

        assert_eq!(
            match db.stream_find_by_publish_key(&s.publish_key) {
                DbLookup::Ok(s) => s.id,
                _ => panic!("publish key lookup failed"),
            },
            "stream1"
        );
        assert!(matches!(
            db.viewer_find_by_play_key(&s.play_key),
            DbLookup::Ok(_)
        ));
        assert!(matches!(
            db.stream_find_by_stats_key(&s.stats_key),
            DbLookup::Ok(_)
        ));
        assert!(matches!(
            db.stream_find_by_stats_key("wrong_key"),
            DbLookup::Missing
        ));

        assert_eq!(db.stream_list().len(), 1);
    }

    #[test]
    fn publishers_players_and_stats() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();

        let mut p = Publisher {
            id: "pub1".to_string(),
            stream_id: "stream1".to_string(),
            app: "live".to_string(),
            stream_name: "test".to_string(),
            video_codec: "h264".to_string(),
            audio_codec: "aac".to_string(),
            video_width: 1920,
            video_height: 1080,
            fps: 60.0,
            audio_sample_rate: 48000,
            audio_channels: 2,
            bytes_in: 1024768,
            bitrate_kbps: 2500.0,
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&p));
        assert_eq!(db.publisher_list(Some("stream1")).len(), 1);

        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };
        let player = Player {
            id: "pl1".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id,
            app: "live".to_string(),
            stream_name: "test".to_string(),
            bytes_out: 512000,
            bitrate_kbps: 2400.0,
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&player));
        assert_eq!(db.player_list(Some("stream1")).len(), 1);

        let stat = StatSample {
            stream_id: "stream1".to_string(),
            bitrate_in_kbps: 2500.0,
            fps: 60.0,
            width: 1920,
            height: 1080,
            video_codec: "h264".to_string(),
            audio_codec: "aac".to_string(),
            player_count: 1,
            ts: now_ts(),
        };
        assert!(db.stat_add(&stat));
        assert_eq!(db.stat_recent("stream1", 10).len(), 1);

        // Deactivate publisher via update, then it must drop out of the
        // active list.
        p.active = false;
        assert!(db.publisher_update("pub1", &p));
        assert_eq!(db.publisher_list(Some("stream1")).len(), 0);
    }

    #[test]
    fn stream_disable_marks_pending_delete_and_disables() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "pending",
            "pub_pending",
            "pl_pending",
            "st_pending",
        ))
        .unwrap();

        assert_eq!(db.stream_disable("pending"), Some(true));
        let DbLookup::Ok(stream) = db.stream_get("pending") else {
            panic!("stream should still exist while pending delete");
        };
        assert!(!stream.enabled);
        assert_eq!(db.stream_ids_pending_delete(), vec!["pending".to_string()]);
    }

    #[test]
    fn stream_delete_token_fences_a_same_second_replacement() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream("tok", "pub_t", "pl_t", "st_t"))
            .unwrap();
        let DbLookup::Ok(original) = db.stream_get("tok") else {
            panic!("stream missing");
        };
        let (_, token) = match db.stream_get_with_token("tok") {
            DbLookup::Ok(pair) => pair,
            _ => panic!("stream missing"),
        };
        assert_eq!(token.len(), 32, "the token must be a random 128-bit hex id");

        // Same id, same second, different row identity: the token refuses it.
        assert_eq!(db.stream_disable("tok"), Some(true));
        assert_eq!(db.stream_delete_if_pending("tok"), Some(true));
        db.stream_add(&Stream {
            created_at: original.created_at,
            ..sample_stream("tok", "pub_t2", "pl_t2", "st_t2")
        })
        .unwrap();
        let (_, replacement_token) = match db.stream_get_with_token("tok") {
            DbLookup::Ok(pair) => pair,
            _ => panic!("stream missing"),
        };
        assert_ne!(token, replacement_token);
        assert_eq!(
            db.stream_disable_expecting("tok", Some(original.created_at), Some(&token)),
            Some(StreamDisableOutcome::Stale)
        );
        assert!(matches!(
            db.stream_get("tok"),
            DbLookup::Ok(stream) if stream.enabled
        ));
        // The replacement's own token still applies.
        assert_eq!(
            db.stream_disable_expecting("tok", Some(original.created_at), Some(&replacement_token)),
            Some(StreamDisableOutcome::Disabled)
        );
    }

    #[test]
    fn explicit_delete_token_is_stored_verbatim() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("repl", "pub_repl", "pl_repl", "st_repl");
        let viewer = StreamViewer {
            id: "v_repl".into(),
            stream_id: "repl".into(),
            name: "Player 1".into(),
            play_key: s.play_key.clone(),
            enabled: true,
            created_at: s.created_at,
        };
        let token = "0123456789abcdef0123456789abcdef";
        db.stream_add_with_viewer_with_token(&s, &viewer, token)
            .unwrap();
        assert!(matches!(
            db.stream_get_with_token("repl"),
            DbLookup::Ok((_, stored)) if stored == token
        ));
    }

    #[test]
    fn legacy_delete_token_is_deterministic() {
        assert_eq!(
            legacy_delete_token("stream-a", "pub_key_a"),
            legacy_delete_token("stream-a", "pub_key_a")
        );
        assert_ne!(
            legacy_delete_token("stream-a", "pub_key_a"),
            legacy_delete_token("stream-a", "pub_key_b")
        );
    }

    #[test]
    fn stream_disable_expecting_fences_a_replacement_row() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream("fenced", "pub_f", "pl_f", "st_f"))
            .unwrap();
        let DbLookup::Ok(original) = db.stream_get("fenced") else {
            panic!("stream missing");
        };
        // Wrong identity: the row stays enabled and not pending.
        assert_eq!(
            db.stream_disable_expecting("fenced", Some(original.created_at + 1), None),
            Some(StreamDisableOutcome::Stale)
        );
        assert!(matches!(
            db.stream_get("fenced"),
            DbLookup::Ok(stream) if stream.enabled
        ));
        // Right identity disables it.
        assert_eq!(
            db.stream_disable_expecting("fenced", Some(original.created_at), None),
            Some(StreamDisableOutcome::Disabled)
        );
        assert_eq!(db.stream_ids_pending_delete(), vec!["fenced".to_string()]);
        // An absent row is reported separately from a replaced one.
        assert_eq!(
            db.stream_disable_expecting("gone", Some(1), None),
            Some(StreamDisableOutcome::Missing)
        );
    }

    #[test]
    fn stream_set_enabled_preserving_pending_delete_keeps_the_marker() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream("preserve", "pub_pre", "pl_pre", "st_pre"))
            .unwrap();
        assert_eq!(db.stream_disable("preserve"), Some(true));

        assert!(db.stream_set_enabled_preserving_pending_delete("preserve", false));

        let DbLookup::Ok(stream) = db.stream_get("preserve") else {
            panic!("stream should remain");
        };
        assert!(!stream.enabled, "the fallback still disables the row");
        // A restart must still be able to finish the accepted delete.
        assert_eq!(db.stream_pending_delete("preserve"), Some(true));
    }

    #[test]
    fn stream_set_enabled_clears_pending_delete() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream("rollback", "pub_roll", "pl_roll", "st_roll"))
            .unwrap();
        assert_eq!(db.stream_disable("rollback"), Some(true));
        assert!(db.stream_set_enabled("rollback", true));

        let DbLookup::Ok(stream) = db.stream_get("rollback") else {
            panic!("stream should remain after rollback");
        };
        assert!(stream.enabled);
        assert!(db.stream_ids_pending_delete().is_empty());
    }

    #[test]
    fn stream_delete_cascades_active_publishers() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "cascade",
            "pub_cascade",
            "pl_cascade",
            "st_cascade",
        ))
        .unwrap();
        db.publisher_try_acquire(&Publisher {
            id: "pub_cascade_1".to_string(),
            stream_id: "cascade".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        });

        assert!(matches!(db.stream_delete("cascade"), Some(true)));
        assert_eq!(db.publisher_list(Some("cascade")).len(), 0);
        assert!(matches!(db.stream_get("cascade"), DbLookup::Missing));
    }

    #[test]
    fn stream_delete_releases_cascaded_player_slots() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("cascade_players", "pub_cp", "pl_cp", "st_cp");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        assert!(db.player_try_acquire(&Player {
            id: "cascade_player_1".to_string(),
            stream_id: "cascade_players".to_string(),
            viewer_id: viewer.id.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 1);

        assert!(matches!(db.stream_delete("cascade_players"), Some(true)));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);
    }

    #[test]
    fn player_count_resync_keeps_the_old_counts_when_the_read_fails() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("resync_fail", "pub_rf", "pl_rf", "st_rf");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        assert!(db.player_try_acquire(&Player {
            id: "resync_player".to_string(),
            stream_id: "resync_fail".to_string(),
            viewer_id: viewer.id.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 1);
        db.with_conn(|c| c.execute("DROP TABLE players", []))
            .unwrap();
        db.resync_player_counts();
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 1);
    }

    #[test]
    fn player_count_resync_counts_durable_and_pending_slots() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("resync_ok", "pub_rok", "pl_rok", "st_rok");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        assert!(db.player_try_acquire(&Player {
            id: "resync_ok_player".to_string(),
            stream_id: "resync_ok".to_string(),
            viewer_id: viewer.id.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
        assert!(db.player_reserve(&viewer.id));
        db.resync_player_counts();
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 2);
    }

    #[test]
    fn player_count_resync_keeps_counts_when_a_row_cannot_be_decoded() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("resync_bad", "pub_rb", "pl_rb", "st_rb");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        assert!(db.player_try_acquire(&Player {
            id: "resync_bad_player".to_string(),
            stream_id: "resync_bad".to_string(),
            viewer_id: viewer.id.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
        db.conn
            .lock()
            .execute("INSERT INTO players (id,stream_id,viewer_id,connected_at,active) VALUES ('bad_row','resync_bad',CAST(x'ff' AS TEXT),0,1)", [])
            .unwrap();
        db.resync_player_counts();
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 1);
    }

    #[test]
    fn pending_stream_delete_releases_cascaded_player_slots() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("pending_players", "pub_ppd", "pl_ppd", "st_ppd");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        assert!(db.player_try_acquire(&Player {
            id: "pending_player".to_string(),
            stream_id: "pending_players".to_string(),
            viewer_id: viewer.id.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
        db.with_conn(|c| {
            c.execute(
                "UPDATE streams SET enabled=0,pending_delete=1 WHERE id='pending_players'",
                [],
            )
            .unwrap()
        });
        assert_eq!(db.stream_delete_if_pending("pending_players"), Some(true));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);
    }

    #[test]
    fn max_length_stream_id_round_trips() {
        let db = Db::open(":memory:").unwrap();
        let long_id = "a".repeat(63);
        db.stream_add(&sample_stream(&long_id, "pub_long", "pl_long", "st_long"))
            .unwrap();

        let DbLookup::Ok(got) = db.stream_get(&long_id) else {
            panic!("long id stream not found");
        };
        assert_eq!(got.id.len(), 63);
        assert_eq!(got.id, long_id);
    }

    /// Regression test mirroring the C suite's #9: on_close-style updates
    /// must only ever deactivate the publisher whose stream_id they were
    /// looked up for, never a different stream's publisher.
    #[test]
    fn on_close_targets_correct_publisher() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_1",
            "pl_key_1",
            "st_key_1",
        ))
        .unwrap();
        db.stream_add(&sample_stream(
            "stream2",
            "pub_key_2",
            "pl_key_2",
            "st_key_2",
        ))
        .unwrap();

        db.publisher_try_acquire(&Publisher {
            id: "pub_1000_abc".to_string(),
            stream_id: "stream1".to_string(),
            app: "live".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        });
        db.publisher_try_acquire(&Publisher {
            id: "pub_1000_def".to_string(),
            stream_id: "stream2".to_string(),
            app: "live".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        });

        // Simulate on_close for pub1: find by publish_key -> stream_id -> list.
        let DbLookup::Ok(stream1) = db.stream_get("stream1") else {
            panic!("stream not found");
        };
        let DbLookup::Ok(found) = db.stream_find_by_publish_key(&stream1.publish_key) else {
            panic!("publish key not found");
        };
        let mut pubs = db.publisher_list(Some(&found.id));
        assert_eq!(pubs.len(), 1);
        assert_eq!(pubs[0].id, "pub_1000_abc");

        pubs[0].active = false;
        db.publisher_update(&pubs[0].id, &pubs[0]);

        let active_stream2 = db.publisher_list(Some("stream2"));
        assert_eq!(active_stream2.len(), 1);
        assert_eq!(active_stream2[0].id, "pub_1000_def");
        assert!(active_stream2[0].active);

        assert_eq!(db.publisher_list(Some("stream1")).len(), 0);
    }

    #[test]
    fn viewer_and_stream_by_play_key_matches_two_query_lookup() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let viewer = StreamViewer {
            id: "viewer1".to_string(),
            stream_id: "stream1".to_string(),
            name: "Viewer".to_string(),
            play_key: crate::keygen::test_pad_access_key("viewer_play_key_0123456789ab"),
            enabled: true,
            created_at: now_ts(),
        };
        db.viewer_add(&viewer).unwrap();

        let DbLookup::Ok((got_viewer, got_stream)) =
            db.viewer_and_stream_by_play_key(&viewer.play_key)
        else {
            panic!("combined lookup failed");
        };
        assert_eq!(got_viewer, viewer);
        assert_eq!(got_stream, s);

        // Matches the semantics of the two-query path it replaces: unknown,
        // malformed, and disabled play keys are all `Missing`.
        assert!(matches!(
            db.viewer_and_stream_by_play_key("no-such-key"),
            DbLookup::Missing
        ));

        let mut disabled = viewer.clone();
        disabled.id = "viewer2".to_string();
        disabled.play_key =
            crate::keygen::test_pad_access_key("viewer_play_key_disabled_0123456789");
        disabled.enabled = false;
        db.viewer_add(&disabled).unwrap();
        assert!(matches!(
            db.viewer_and_stream_by_play_key(&disabled.play_key),
            DbLookup::Missing
        ));
    }

    #[test]
    fn player_try_acquire_enforces_per_key_connection_cap() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        for i in 0..MAX_CONNECTIONS_PER_PLAY_KEY {
            let player = Player {
                id: format!("pl{i}"),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            };
            assert!(db.player_try_acquire(&player), "slot {i} should succeed");
        }

        let overflow = Player {
            id: "pl_overflow".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(!db.player_try_acquire(&overflow));
    }

    #[test]
    fn player_active_count_for_viewer_tracks_acquire_and_release() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);

        let player = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&player));
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            1,
            "a successful acquire must increment the in-memory counter"
        );

        let mut released = player;
        released.active = false;
        assert!(db.player_update("pl0", &released));
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            0,
            "releasing (deactivating) must decrement the in-memory counter"
        );

        // Duplicate release (e.g. a retried disconnect) must not underflow.
        assert!(db.player_update("pl0", &released));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);
    }

    #[test]
    fn player_active_count_for_viewer_unaffected_by_failed_acquire() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        for i in 0..MAX_CONNECTIONS_PER_PLAY_KEY {
            assert!(db.player_try_acquire(&Player {
                id: format!("pl{i}"),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            }));
        }
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            MAX_CONNECTIONS_PER_PLAY_KEY as u64
        );

        assert!(!db.player_try_acquire(&Player {
            id: "pl_overflow".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        }));
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            MAX_CONNECTIONS_PER_PLAY_KEY as u64,
            "a rejected (over-cap) acquire must not increment the counter"
        );
    }

    #[test]
    fn disabled_or_pending_stream_rejects_new_session_rows() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        // begin_delete / disable sets enabled=0 and pending_delete=1. A worker
        // authorization that already passed its earlier lookup must not be
        // able to insert a session row for the stream after that point.
        assert_eq!(db.stream_disable("stream1"), Some(true));

        let publisher = Publisher {
            id: "pub_after_disable".to_string(),
            stream_id: "stream1".to_string(),
            app: "live".to_string(),
            stream_name: s.name.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(!db.publisher_try_acquire(&publisher));

        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };
        assert!(!db.player_try_acquire(&Player {
            id: "pl_after_disable".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        }));
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            0,
            "a rejected insert must release the in-memory slot"
        );

        // Re-enabling the stream clears pending_delete and admits sessions.
        assert!(db.stream_set_enabled("stream1", true));
        assert!(db.publisher_try_acquire(&publisher));
    }

    #[test]
    fn players_deactivate_for_viewer_zeroes_active_count() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        for i in 0..3 {
            assert!(db.player_try_acquire(&Player {
                id: format!("pl{i}"),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            }));
        }
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 3);

        assert!(db.players_deactivate_for_viewer(&viewer.id));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);

        // Idempotent: calling it again (e.g. a duplicate revoke) must not panic
        // or underflow.
        assert!(db.players_deactivate_for_viewer(&viewer.id));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 0);
    }

    #[test]
    fn players_deactivate_for_viewer_keeps_in_flight_reservations_counted() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        // Deactivate while a reserved slot's `players` row is still in flight:
        // the row is written afterwards and must remain counted, otherwise the
        // cap is enforced against a counter that does not know about it.
        assert!(db.player_reserve(&viewer.id));
        assert!(db.players_deactivate_for_viewer(&viewer.id));
        let reserved = Player {
            id: "pl_reserved".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_insert_reserved(&reserved));
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            1,
            "the row written from an in-flight reservation must stay counted"
        );

        for i in 0..MAX_CONNECTIONS_PER_PLAY_KEY - 1 {
            assert!(db.player_try_acquire(&Player {
                id: format!("pl{i}"),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            }));
        }
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            MAX_CONNECTIONS_PER_PLAY_KEY as u64
        );
        assert!(
            !db.player_try_acquire(&Player {
                id: "pl_overflow".to_string(),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            }),
            "the in-flight reservation must still consume a cap slot"
        );
    }

    #[test]
    fn access_keys_must_be_globally_unique_across_streams_and_roles() {
        let db = Db::open(":memory:").unwrap();
        let publish_key = "pub_collision_key_with_sufficient_len01";
        let stream_a = Stream {
            id: "stream_a".to_string(),
            name: "Stream A".to_string(),
            app: "live".to_string(),
            publish_key: publish_key.to_string(),
            play_key: "play_a_key_with_sufficient_length_here01".to_string(),
            stats_key: "stats_a_key_with_sufficient_length_here01".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        assert!(db.stream_add(&stream_a).is_ok());

        let stream_b = Stream {
            id: "stream_b".to_string(),
            name: "Stream B".to_string(),
            app: "live".to_string(),
            publish_key: "pub_b_key_with_sufficient_length_here01".to_string(),
            play_key: publish_key.to_string(),
            stats_key: "stats_b_key_with_sufficient_length_here01".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        assert_eq!(
            db.stream_add(&stream_b),
            Err(StreamAddError::Duplicate),
            "play_key must not reuse another stream's publish_key"
        );

        let viewer = StreamViewer {
            id: "vi_extra".to_string(),
            stream_id: "stream_a".to_string(),
            name: "Extra".to_string(),
            play_key: publish_key.to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        assert_eq!(
            db.viewer_add(&viewer),
            Err(ViewerAddError::Duplicate),
            "viewer play_key must not reuse another stream's publish_key"
        );
    }

    #[test]
    fn viewer_add_maps_primary_key_collision_to_duplicate() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream_pk",
            "pub_pk_key_with_sufficient_length_here",
            "play_pk_key_with_sufficient_length_here",
            "stats_pk_key_with_sufficient_length_here",
        ))
        .unwrap();
        let first = StreamViewer {
            id: "viewer_same_id".to_string(),
            stream_id: "stream_pk".to_string(),
            name: "First".to_string(),
            play_key: crate::keygen::test_pad_access_key("viewer_pk_play_a_xxxxxxxxxxxx"),
            enabled: true,
            created_at: now_ts(),
        };
        db.viewer_add(&first).unwrap();
        let same_id = StreamViewer {
            id: "viewer_same_id".to_string(),
            stream_id: "stream_pk".to_string(),
            name: "Second".to_string(),
            play_key: crate::keygen::test_pad_access_key("viewer_pk_play_b_xxxxxxxxxxxx"),
            enabled: true,
            created_at: now_ts(),
        };
        assert_eq!(
            db.viewer_add(&same_id),
            Err(ViewerAddError::Duplicate),
            "PRIMARY KEY collision on viewer id must be Duplicate, not Db"
        );
    }

    #[test]
    fn viewer_add_maps_unique_play_key_insert_race_to_duplicate() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream_uq",
            "pub_uq_key_with_sufficient_length_here",
            "play_uq_key_with_sufficient_length_here",
            "stats_uq_key_with_sufficient_length_here",
        ))
        .unwrap();
        db.with_conn(|c| {
            c.execute_batch(
                "CREATE TRIGGER race_uq BEFORE INSERT ON stream_viewers \
                 WHEN NEW.id != 'preempted' \
                 BEGIN \
                   INSERT INTO stream_viewers (id,stream_id,name,play_key,enabled,created_at) \
                   VALUES ('preempted', NEW.stream_id, 'x', NEW.play_key, 1, 0); \
                 END;",
            )
        })
        .unwrap();
        let viewer = StreamViewer {
            id: "viewer_racer".to_string(),
            stream_id: "stream_uq".to_string(),
            name: "Racer".to_string(),
            play_key: crate::keygen::test_pad_access_key("viewer_uq_race_key_xxxxxxxxxx"),
            enabled: true,
            created_at: now_ts(),
        };
        assert_eq!(
            db.viewer_add(&viewer),
            Err(ViewerAddError::Duplicate),
            "UNIQUE play_key race at INSERT must be Duplicate"
        );
    }

    #[test]
    fn startup_audit_detects_pre_existing_cross_stream_key_collision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("collisions.db");
        let path_str = path.to_str().unwrap();

        // Seed a database the way a pre-fix build could have: two streams
        // whose keys collide, inserted directly so the current uniqueness
        // checks in stream_add/viewer_add are bypassed.
        {
            let db = Db::open(path_str).unwrap();
            let stream_a = sample_stream("audit_a", "pub_audit_a", "play_audit_a", "stats_audit_a");
            assert!(db.stream_add(&stream_a).is_ok());
        }
        {
            let conn = Connection::open(path_str).unwrap();
            let colliding_key = crate::keygen::test_pad_access_key("pub_audit_a");
            conn.execute(
                "INSERT INTO streams \
                 (id,name,app,publish_key,play_key,stats_key,enabled,created_at,delete_token) \
                 VALUES ('audit_b','Stream B','live',?,?,?,1,0,'auditbtoken')",
                params![
                    crate::keygen::test_pad_access_key("pub_audit_b"),
                    colliding_key,
                    crate::keygen::test_pad_access_key("stats_audit_b"),
                ],
            )
            .unwrap();

            assert_eq!(Db::audit_cross_stream_key_collisions(&conn), 1);
            // No collision left once the offending row is gone.
            conn.execute("DELETE FROM streams WHERE id='audit_b'", [])
                .unwrap();
            assert_eq!(Db::audit_cross_stream_key_collisions(&conn), 0);
        }
    }

    #[test]
    fn publisher_update_rejects_second_active_slot_on_stream() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();

        let first = Publisher {
            id: "pub1".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        let second = Publisher {
            id: "pub2".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&first));
        let mut inactive = first.clone();
        inactive.active = false;
        assert!(db.publisher_update("pub1", &inactive));
        assert!(db.publisher_try_acquire(&second));

        let mut ghost = first;
        ghost.active = true;
        assert!(
            !db.publisher_update("pub1", &ghost),
            "publisher_update must not create a second active publisher on the same stream"
        );
        assert_eq!(db.publisher_list(Some("stream1")).len(), 1);
    }

    #[test]
    fn publisher_update_skips_active_slot_recheck_on_same_stream_flush() {
        // A periodic stats flush (active stays true, stream_id unchanged) is
        // not a reactivation and must not re-run the active-slot uniqueness
        // check — only a real inactive -> active (or cross-stream) transition
        // does. Prove the boundary by manually inserting a second "phantom"
        // active row that bypasses publisher_try_acquire/update entirely: if
        // the flush still ran the check, it would find this row and (wrongly)
        // reject the flush of an already-valid publisher.
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();

        let first = Publisher {
            id: "pub1".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&first));

        {
            let conn = db.conn.lock();
            conn.execute(
                "INSERT INTO publishers (id,stream_id,connected_at,active) VALUES ('phantom','stream1',0,1)",
                [],
            )
            .unwrap();
        }

        let mut flushed = first;
        flushed.bitrate_kbps = 4200.0;
        assert!(
            db.publisher_update("pub1", &flushed),
            "a stats flush that keeps active=true on the same stream must not be rejected \
             by the active-slot check, which only guards real transitions"
        );
    }

    #[test]
    fn publisher_update_stats_does_not_resurrect_inactive_row() {
        // Models the cluster TOCTOU: stats clone still has active=true after
        // release_publisher wrote active=false. The stats path must not flip
        // the row back to active.
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();

        let first = Publisher {
            id: "pub1".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            bytes_in: 100,
            bitrate_kbps: 1000.0,
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&first));

        let mut inactive = first.clone();
        inactive.active = false;
        assert!(db.publisher_update("pub1", &inactive));
        assert!(db.publisher_list(Some("stream1")).is_empty());

        let mut stale_stats = first;
        stale_stats.active = true;
        stale_stats.bytes_in = 9999;
        stale_stats.bitrate_kbps = 4200.0;
        assert!(
            !db.publisher_update_stats("pub1", &stale_stats),
            "stats flush against an inactive row must be a no-op"
        );
        assert!(
            db.publisher_list(Some("stream1")).is_empty(),
            "stale stats flush must not resurrect active=1"
        );
        // A genuine replacement acquire must still succeed.
        assert!(db.publisher_try_acquire(&Publisher {
            id: "pub2".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
    }

    #[test]
    fn publisher_update_stats_updates_active_row() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();

        let first = Publisher {
            id: "pub1".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&first));

        let mut flushed = first;
        flushed.bytes_in = 42_000;
        flushed.bitrate_kbps = 4200.0;
        flushed.rtt_ms = 12.5;
        flushed.video_codec = "avc1".into();
        assert!(db.publisher_update_stats("pub1", &flushed));
        let listed = db.publisher_list(Some("stream1"));
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].bytes_in, 42_000);
        assert_eq!(listed[0].bitrate_kbps, 4200.0);
        assert_eq!(listed[0].rtt_ms, 12.5);
        assert_eq!(listed[0].video_codec, "avc1");
        assert!(listed[0].active);
    }

    #[test]
    fn player_update_respects_per_viewer_connection_cap() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        let mut ids = Vec::new();
        for i in 0..MAX_CONNECTIONS_PER_PLAY_KEY {
            let id = format!("pl{i}");
            assert!(db.player_try_acquire(&Player {
                id: id.clone(),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            }));
            ids.push(id);
        }

        let evicted = Player {
            id: ids[0].clone(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: false,
            ..Default::default()
        };
        assert!(db.player_update(&ids[0], &evicted));
        assert!(db.player_try_acquire(&Player {
            id: "pl_replacement".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        }));

        let mut reactivate = evicted.clone();
        reactivate.active = true;
        assert!(
            !db.player_update(&ids[0], &reactivate),
            "player_update must not exceed the per-viewer connection cap"
        );
        assert_eq!(
            db.player_list(Some("stream1")).len(),
            MAX_CONNECTIONS_PER_PLAY_KEY
        );
    }

    #[test]
    fn player_update_read_error_fails_closed_without_reserving_a_slot() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "sts_key_789");
        db.stream_add(&s).unwrap();
        let viewer = db.viewer_list(&s.id).swap_remove(0);
        assert!(db.player_try_acquire(&Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        }));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 1);

        // A swallowed read error would reserve a slot that is never released.
        db.conn
            .lock()
            .execute(
                "UPDATE players SET viewer_id=CAST(x'80' AS TEXT) WHERE id='pl0'",
                [],
            )
            .unwrap();
        let update = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(!db.player_update("pl0", &update));
        assert_eq!(db.player_active_count_for_viewer(&viewer.id), 1);
    }

    #[test]
    fn player_update_skips_connection_cap_recheck_on_same_viewer_flush() {
        // Mirrors publisher_update_skips_active_slot_recheck_on_same_stream_flush:
        // a stats flush that keeps active=true for the same viewer_id is not
        // a reactivation and must not re-run the per-viewer connection-cap
        // check. Fill the viewer's slots for real (via player_try_acquire,
        // which is what actually drives `active_player_counts`) so a broken
        // skip would make this flush's own slot reject itself.
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        let first = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&first));
        for i in 1..MAX_CONNECTIONS_PER_PLAY_KEY {
            assert!(db.player_try_acquire(&Player {
                id: format!("pl{i}"),
                stream_id: "stream1".to_string(),
                viewer_id: viewer.id.clone(),
                connected_at: now_ts(),
                active: true,
                ..Default::default()
            }));
        }
        assert_eq!(
            db.player_active_count_for_viewer(&viewer.id),
            MAX_CONNECTIONS_PER_PLAY_KEY as u64
        );

        let mut flushed = first;
        flushed.bitrate_kbps = 1500.0;
        assert!(
            db.player_update("pl0", &flushed),
            "a stats flush that keeps active=true for the same viewer must not be rejected \
             by the connection-cap check, which only guards real transitions"
        );
    }

    #[test]
    fn player_update_stats_does_not_resurrect_inactive_row() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        let first = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            bytes_out: 100,
            bitrate_kbps: 800.0,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&first));

        let mut inactive = first.clone();
        inactive.active = false;
        assert!(db.player_update("pl0", &inactive));
        assert!(db.player_list(Some("stream1")).is_empty());

        let mut stale_stats = first;
        stale_stats.active = true;
        stale_stats.bytes_out = 9999;
        stale_stats.bitrate_kbps = 1500.0;
        assert!(!db.player_update_stats("pl0", &stale_stats));
        assert!(
            db.player_list(Some("stream1")).is_empty(),
            "stale stats flush must not resurrect active=1"
        );
    }

    #[test]
    fn player_update_stats_updates_active_row() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };

        let first = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&first));

        let mut flushed = first;
        flushed.bytes_out = 8192;
        flushed.bitrate_kbps = 1500.0;
        flushed.rtt_ms = 8.0;
        assert!(db.player_update_stats("pl0", &flushed));
        let listed = db.player_list(Some("stream1"));
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].bytes_out, 8192);
        assert_eq!(listed[0].bitrate_kbps, 1500.0);
        assert_eq!(listed[0].rtt_ms, 8.0);
        assert!(listed[0].active);
    }

    #[test]
    fn queued_player_stats_are_written_by_flush_in_one_batch() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };
        let row = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&row));

        let mut older = row.clone();
        older.bytes_out = 100;
        let mut newer = row.clone();
        newer.bytes_out = 200;
        newer.rtt_ms = 5.0;
        db.queue_player_stats("pl0", &older);
        db.queue_player_stats("pl0", &newer);
        assert_eq!(
            db.player_list(Some("stream1"))[0].bytes_out,
            0,
            "queueing must not touch SQLite"
        );
        assert_eq!(db.flush_pending_stats(), 1, "latest queue per row wins");
        let listed = db.player_list(Some("stream1"));
        assert_eq!(listed[0].bytes_out, 200);
        assert_eq!(listed[0].rtt_ms, 5.0);
        assert_eq!(db.flush_pending_stats(), 0);
    }

    #[test]
    fn flush_pending_stats_requeues_and_retries_after_commit_failure() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();
        let row = Publisher {
            id: "pub0".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(db.publisher_try_acquire(&row));
        let mut stats = row.clone();
        stats.bytes_in = 1234;
        db.queue_publisher_stats("pub0", &stats);
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER block_stats_flush BEFORE UPDATE OF bytes_in ON publishers
                 BEGIN SELECT RAISE(ROLLBACK, 'blocked'); END;",
            )
        })
        .unwrap();

        assert_eq!(db.flush_pending_stats(), 0);
        assert_eq!(db.publisher_list(Some("stream1"))[0].bytes_in, 0);

        db.with_conn(|conn| conn.execute("DROP TRIGGER block_stats_flush", []))
            .unwrap();
        assert_eq!(db.flush_pending_stats(), 1);
        assert_eq!(db.publisher_list(Some("stream1"))[0].bytes_in, 1234);
    }

    #[test]
    fn queued_stats_never_leak_across_release_or_reactivation() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };
        let row = Player {
            id: "pl0".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id.clone(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        };
        assert!(db.player_try_acquire(&row));

        // Stats queued, then the session is released before the flush.
        let mut stale = row.clone();
        stale.bytes_out = 9999;
        db.queue_player_stats("pl0", &stale);
        let mut released = row.clone();
        released.active = false;
        assert!(db.player_update("pl0", &released));
        // Reactivated (same row id) for a new session.
        assert!(db.player_update("pl0", &row));

        db.flush_pending_stats();
        let listed = db.player_list(Some("stream1"));
        assert_eq!(listed.len(), 1);
        assert_eq!(
            listed[0].bytes_out, 0,
            "the previous session's queued stats must not reach the new one"
        );

        // A queue that races a release (flushed after it) is a no-op.
        db.queue_player_stats("pl0", &stale);
        let conn = db.conn.lock();
        conn.execute("UPDATE players SET active=0 WHERE id='pl0'", [])
            .unwrap();
        drop(conn);
        db.flush_pending_stats();
        assert!(
            db.player_list(Some("stream1")).is_empty(),
            "a late flush must not resurrect a released row"
        );
    }

    #[test]
    fn legacy_short_access_keys_are_rejected_at_lookup() {
        let db = Db::open(":memory:").unwrap();
        let s = Stream {
            id: "legacy".to_string(),
            name: "Legacy".to_string(),
            app: "live".to_string(),
            publish_key: "a".to_string(),
            play_key: "b".to_string(),
            stats_key: "c".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        assert!(db.stream_add(&s).is_ok());

        assert!(matches!(
            db.stream_find_by_publish_key("a"),
            DbLookup::Missing
        ));
        assert!(matches!(
            db.stream_find_by_publish_key_any("a"),
            DbLookup::Missing
        ));
        assert!(matches!(db.viewer_find_by_play_key("b"), DbLookup::Missing));
        assert!(matches!(
            db.stream_find_by_stats_key("c"),
            DbLookup::Missing
        ));
    }

    #[test]
    fn stream_ids_returns_empty_then_every_id() {
        let db = Db::open(":memory:").unwrap();
        assert!(matches!(db.stream_ids(), DbLookup::Ok(ids) if ids.is_empty()));

        db.stream_add(&sample_stream(
            "ids_one",
            "pub_ids_1",
            "play_ids_1",
            "st_ids_1",
        ))
        .unwrap();
        db.stream_add(&sample_stream(
            "ids_two",
            "pub_ids_2",
            "play_ids_2",
            "st_ids_2",
        ))
        .unwrap();

        let DbLookup::Ok(ids) = db.stream_ids() else {
            panic!("stream_ids must succeed");
        };
        assert_eq!(
            ids,
            HashSet::from(["ids_one".to_string(), "ids_two".to_string()])
        );
    }

    #[test]
    fn stream_ids_fails_when_streams_table_is_missing() {
        let db = Db::open(":memory:").unwrap();
        db.with_conn(|c| c.execute("DROP TABLE streams", []))
            .unwrap();
        assert!(
            matches!(db.stream_ids(), DbLookup::Failed),
            "a failed stream-id read must be reported, not treated as empty"
        );
    }

    #[test]
    fn publisher_list_checked_covers_empty_row_decode_and_prepare_failures() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();

        // No publisher rows: the checked variant is Ok(empty), not Failed, and
        // the infallible wrapper is empty as well.
        assert!(matches!(
            db.publisher_list_checked(Some("stream1")),
            DbLookup::Ok(ref list) if list.is_empty()
        ));
        assert!(matches!(
            db.publisher_list_checked(None),
            DbLookup::Ok(ref list) if list.is_empty()
        ));
        assert!(db.publisher_list(Some("stream1")).is_empty());

        assert!(db.publisher_try_acquire(&Publisher {
            id: "pub_plc".to_string(),
            stream_id: "stream1".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
        let DbLookup::Ok(list) = db.publisher_list_checked(Some("stream1")) else {
            panic!("checked publisher list must succeed");
        };
        assert_eq!(list.len(), 1);

        // A row whose bytes_in cannot be decoded fails the whole lookup rather
        // than returning a truncated list, and publisher_list then reports
        // "no publishers" for the same row.
        db.with_conn(|c| {
            c.execute(
                "INSERT INTO publishers \
                 (id,stream_id,app,stream_name,video_codec,audio_codec,video_width,\
                  video_height,fps,audio_sample_rate,audio_channels,bytes_in,\
                  bitrate_kbps,rtt_ms,connected_at,active) \
                 VALUES ('pub_bad','stream1','live','x','h264','aac',0,0,0,0,0,-1,0,0,0,1)",
                [],
            )
        })
        .unwrap();
        assert!(matches!(
            db.publisher_list_checked(Some("stream1")),
            DbLookup::Failed
        ));
        assert!(db.publisher_list(Some("stream1")).is_empty());

        // With the table gone, prepare fails and both variants degrade safely.
        db.with_conn(|c| c.execute("DROP TABLE publishers", []))
            .unwrap();
        assert!(matches!(db.publisher_list_checked(None), DbLookup::Failed));
        assert!(db.publisher_list(None).is_empty());
    }

    #[test]
    fn player_exists_detects_absent_rows_and_fails_closed_on_error() {
        let db = Db::open(":memory:").unwrap();
        let s = sample_stream("stream1", "pub_key_123", "pl_key_456", "st_key_789");
        db.stream_add(&s).unwrap();
        let DbLookup::Ok(viewer) = db.viewer_find_by_play_key(&s.play_key) else {
            panic!("viewer not found");
        };
        assert!(db.player_try_acquire(&Player {
            id: "pl_exists".to_string(),
            stream_id: "stream1".to_string(),
            viewer_id: viewer.id,
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        }));

        assert!(db.player_exists("pl_exists"));
        assert!(!db.player_exists("pl_missing"));

        db.with_conn(|c| c.execute("DROP TABLE players", []))
            .unwrap();
        assert!(
            db.player_exists("pl_exists"),
            "a failed lookup must fail closed so a release keeps retrying"
        );
    }

    #[test]
    fn publisher_exists_detects_absent_rows_and_fails_closed_on_error() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "stream1",
            "pub_key_123",
            "pl_key_456",
            "st_key_789",
        ))
        .unwrap();
        assert!(db.publisher_try_acquire(&Publisher {
            id: "pub_exists".to_string(),
            stream_id: "stream1".to_string(),
            connected_at: now_ts(),
            active: true,
            ..Default::default()
        }));

        assert!(db.publisher_exists("pub_exists"));
        assert!(!db.publisher_exists("pub_missing"));

        db.with_conn(|c| c.execute("DROP TABLE publishers", []))
            .unwrap();
        assert!(
            db.publisher_exists("pub_exists"),
            "a failed lookup must fail closed so a release keeps retrying"
        );
    }

    #[test]
    fn viewer_add_rejects_pending_delete_and_missing_parent() {
        let db = Db::open(":memory:").unwrap();
        db.stream_add(&sample_stream(
            "parent",
            "pub_pending_parent_key_with_sufficient_length",
            "pl_pending_parent_key_with_sufficient_length",
            "st_pending_parent_key_with_sufficient_length",
        ))
        .unwrap();
        assert_eq!(db.stream_disable("parent"), Some(true));

        // A viewer that does not share the parent's play key reaches the
        // parent-guarded INSERT and is rejected while the stream is mid-delete.
        let pending = StreamViewer {
            id: "viewer_pending".to_string(),
            stream_id: "parent".to_string(),
            name: "Pending".to_string(),
            play_key: crate::keygen::test_pad_access_key("viewer_pending_key"),
            enabled: true,
            created_at: now_ts(),
        };
        assert_eq!(
            db.viewer_add(&pending),
            Err(ViewerAddError::ParentUnavailable)
        );

        // A stream id with no row at all is ParentUnavailable too.
        let orphan = StreamViewer {
            id: "viewer_orphan".to_string(),
            stream_id: "no_such_stream".to_string(),
            name: "Orphan".to_string(),
            play_key: crate::keygen::test_pad_access_key("viewer_orphan_key"),
            enabled: true,
            created_at: now_ts(),
        };
        assert_eq!(
            db.viewer_add(&orphan),
            Err(ViewerAddError::ParentUnavailable)
        );
    }
}
