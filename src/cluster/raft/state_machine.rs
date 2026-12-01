//! Raft state machine: applies ClusterCommand to local SQLite app tables.

use futures::{Stream, TryStreamExt};
use std::io::{self, Cursor, SeekFrom};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::RaftStateMachine;
use openraft::{EntryPayload, RaftSnapshotBuilder};
use openraft_legacy::network_v1::SnapshotReceiverFactory;
use parking_lot::Mutex;
use rusqlite::{OptionalExtension, params};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

use crate::cluster::command::{ClusterCommand, ClusterResponse};
use crate::cluster::raft::TypeConfig;
use crate::cluster::raft::snapshot::AppSnapshot;
use crate::db::{Db, OwnerError, StreamAddError, ViewerAddError};

type Entry = EntryOf<TypeConfig>;
type LogId = LogIdOf<TypeConfig>;
type SnapshotMeta = SnapshotMetaOf<TypeConfig>;
type StoredMembership = StoredMembershipOf<TypeConfig>;
type Snapshot = SnapshotOf<TypeConfig, SnapshotBuf>;

/// Snapshot data buffer that refuses to zero-fill a gap the peer never sent.
///
/// OpenRaft's legacy chunked receiver seeks its snapshot writer to the
/// peer-supplied `offset` before every `RaftSnapshot` chunk. `Cursor<Vec<u8>>`
/// satisfies a forward seek by resizing the vector, so a single small chunk
/// carrying a huge offset would make the process allocate that much memory and
/// abort. Rejecting a seek past the bytes already received removes the
/// amplification: the buffer can only grow by data that actually arrived.
#[derive(Clone, Default)]
pub struct SnapshotBuf {
    inner: Cursor<Vec<u8>>,
}

impl SnapshotBuf {
    fn new(data: Vec<u8>) -> Self {
        Self {
            inner: Cursor::new(data),
        }
    }

    pub fn into_inner(self) -> Vec<u8> {
        self.inner.into_inner()
    }

    pub fn get_ref(&self) -> &Vec<u8> {
        self.inner.get_ref()
    }
}

impl AsyncRead for SnapshotBuf {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for SnapshotBuf {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl AsyncSeek for SnapshotBuf {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let received = self.inner.get_ref().len() as u64;
        let target = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => received.checked_add_signed(offset),
            SeekFrom::Current(offset) => self.inner.position().checked_add_signed(offset),
        };
        // A seek may target any byte already written, and nothing further. An
        // overflowing target fails closed for the same reason.
        if target.is_none_or(|offset| offset > received) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot seek is beyond the bytes received",
            ));
        }
        Pin::new(&mut self.inner).start_seek(position)
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(&mut self.inner).poll_complete(cx)
    }
}

/// Side effects that must run after a Raft apply on every node (session markers,
/// in-memory bearer refresh). Delivered via an optional channel set by
/// [`ClusterManager`](crate::cluster::ClusterManager).
#[derive(Debug, Clone)]
pub enum StateEffect {
    DrainStream(String),
    ClearDrainStream(String),
    RevokeViewer(String),
    ApiToken(String),
    /// Ownership rows changed — refresh in-memory tracker immediately.
    OwnershipChanged,
}

#[derive(Clone)]
pub struct SqliteStateMachine {
    db: Arc<Db>,
    last_applied: Arc<Mutex<Option<LogId>>>,
    /// Serializes a command's database writes plus its `last_applied` update
    /// against [`Self::build_snapshot`]'s row read. OpenRaft moves the snapshot
    /// builder onto its own task and returns to the apply queue immediately
    /// (`sm::worker::build_snapshot`), so without this the snapshot can capture
    /// a command's rows while both indices still name the log entry before it.
    apply_lock: Arc<Mutex<()>>,
    last_membership: Arc<Mutex<StoredMembership>>,
    current_snapshot: Arc<Mutex<Option<StoredSnapshot>>>,
    effects: Arc<Mutex<Option<std::sync::mpsc::Sender<StateEffect>>>>,
}

#[derive(Debug, Clone)]
struct StoredSnapshot {
    meta: SnapshotMeta,
    data: Vec<u8>,
}

impl SqliteStateMachine {
    pub fn new(db: Arc<Db>) -> Result<Self, io::Error> {
        let last_applied = Self::load_last_applied(&db)?;
        let last_membership = Self::load_last_membership(&db)?;
        Ok(Self {
            db,
            last_applied: Arc::new(Mutex::new(last_applied)),
            apply_lock: Arc::new(Mutex::new(())),
            last_membership: Arc::new(Mutex::new(last_membership)),
            current_snapshot: Arc::new(Mutex::new(None)),
            effects: Arc::new(Mutex::new(None)),
        })
    }

    fn load_last_applied(db: &Db) -> Result<Option<LogId>, io::Error> {
        db.with_conn(|conn| {
            match conn.query_row(
                "SELECT val FROM raft_meta WHERE key='last_applied'",
                [],
                |r| r.get::<_, String>(0),
            ) {
                Ok(j) => serde_json::from_str(&j).map_err(|e| io::Error::other(e.to_string())),
                Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                Err(e) => Err(io::Error::other(e.to_string())),
            }
        })
    }

    fn load_last_membership(db: &Db) -> Result<StoredMembership, io::Error> {
        db.with_conn(|conn| {
            match conn.query_row(
                "SELECT val FROM raft_meta WHERE key='last_membership'",
                [],
                |r| r.get::<_, String>(0),
            ) {
                Ok(j) => serde_json::from_str(&j).map_err(|e| io::Error::other(e.to_string())),
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    Ok(StoredMembership::new(None, openraft::Membership::default()))
                }
                Err(e) => Err(io::Error::other(e.to_string())),
            }
        })
    }

    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// Register a channel for post-apply session/token side effects.
    pub fn set_effects_tx(&self, tx: std::sync::mpsc::Sender<StateEffect>) {
        *self.effects.lock() = Some(tx);
    }

    pub fn last_membership(&self) -> StoredMembership {
        self.last_membership.lock().clone()
    }

    fn emit_effect(&self, effect: StateEffect) {
        if let Some(tx) = self.effects.lock().as_ref() {
            let _ = tx.send(effect);
        }
    }

    /// Persist `last_applied` (+ optional membership) in one SQLite transaction.
    fn persist_applied_tx(
        &self,
        log_id: LogId,
        membership_json: Option<&str>,
    ) -> Result<(), io::Error> {
        let applied_json =
            serde_json::to_string(&log_id).map_err(|e| io::Error::other(e.to_string()))?;
        self.db.with_conn(|conn| {
            let tx = conn
                .unchecked_transaction()
                .map_err(|e| io::Error::other(e.to_string()))?;
            if let Some(mem) = membership_json {
                tx.execute(
                    "INSERT INTO raft_meta(key,val) VALUES('last_membership',?) \
                     ON CONFLICT(key) DO UPDATE SET val=excluded.val",
                    params![mem],
                )
                .map_err(|e| io::Error::other(e.to_string()))?;
            }
            tx.execute(
                "INSERT INTO raft_meta(key,val) VALUES('last_applied',?) \
                 ON CONFLICT(key) DO UPDATE SET val=excluded.val",
                params![applied_json],
            )
            .map_err(|e| io::Error::other(e.to_string()))?;
            tx.commit().map_err(|e| io::Error::other(e.to_string()))?;
            Ok::<(), io::Error>(())
        })?;
        *self.last_applied.lock() = Some(log_id);
        Ok(())
    }

    fn apply_command(&self, cmd: &ClusterCommand) -> ClusterResponse {
        match cmd {
            ClusterCommand::CreateStream {
                stream,
                default_viewer,
                delete_token,
            } => {
                let token = if delete_token.is_empty() {
                    crate::db::legacy_delete_token(&stream.id, &stream.publish_key)
                } else {
                    delete_token.clone()
                };
                match self
                    .db
                    .stream_add_with_viewer_with_token(stream, default_viewer, &token)
                {
                    Ok(()) => ClusterResponse::Ok,
                    Err(StreamAddError::Duplicate) => ClusterResponse::Duplicate,
                    Err(StreamAddError::Db) => ClusterResponse::Error("db".into()),
                }
            }
            ClusterCommand::BeginDeleteStream {
                id,
                expected_created_at,
                expected_delete_token,
            } => match self.db.stream_disable_expecting(
                id,
                *expected_created_at,
                expected_delete_token.as_deref(),
            ) {
                Some(crate::db::StreamDisableOutcome::Disabled) => {
                    self.emit_effect(StateEffect::DrainStream(id.clone()));
                    ClusterResponse::Ok
                }
                Some(crate::db::StreamDisableOutcome::Missing) => ClusterResponse::NotFound,
                // The id now belongs to a replacement the delete was not
                // accepted for: report the conflict without mutating anything.
                Some(crate::db::StreamDisableOutcome::Stale) => ClusterResponse::Conflict,
                None => ClusterResponse::Error("db".into()),
            },
            ClusterCommand::FinalizeDeleteStream { id } => {
                // Only delete while still pending — a stale recovery proposal
                // from a lagging replica must not wipe a stream that was
                // re-enabled (or never deleted) on the leader.
                match self.db.stream_delete_if_pending(id) {
                    Some(true) => {
                        self.emit_effect(StateEffect::ClearDrainStream(id.clone()));
                        ClusterResponse::Ok
                    }
                    // Authoritative on the leader: distinguish a genuinely
                    // absent row (NotFound) from one that still exists but is
                    // no longer pending (Conflict), so a requesting follower
                    // never has to re-check its possibly-stale local state.
                    Some(false) => match self.db.stream_get(id) {
                        crate::db::DbLookup::Missing => ClusterResponse::NotFound,
                        crate::db::DbLookup::Failed => ClusterResponse::Error("db".into()),
                        crate::db::DbLookup::Ok(_) => ClusterResponse::Conflict,
                    },
                    None => ClusterResponse::Error("db".into()),
                }
            }
            ClusterCommand::SetStreamEnabled {
                id,
                enabled,
                preserve_pending_delete,
            } => {
                let updated = if *preserve_pending_delete {
                    self.db
                        .stream_set_enabled_preserving_pending_delete(id, *enabled)
                } else {
                    self.db.stream_set_enabled(id, *enabled)
                };
                if updated {
                    ClusterResponse::Ok
                } else {
                    // Missing stream is idempotent (e.g. delete-rollback after
                    // finalize already removed the row). Do not return Error —
                    // that stalls Raft apply for every follower.
                    match self.db.stream_get(id) {
                        crate::db::DbLookup::Missing => ClusterResponse::NotFound,
                        _ => ClusterResponse::Error("db".into()),
                    }
                }
            }
            ClusterCommand::CreateViewer { viewer } => match self.db.viewer_add(viewer) {
                Ok(()) => ClusterResponse::Ok,
                Err(ViewerAddError::Duplicate) => ClusterResponse::Duplicate,
                // A CreateViewer ordered after BeginDeleteStream must not
                // resurrect a play key on a stream that is mid-delete.
                Err(ViewerAddError::ParentUnavailable) => ClusterResponse::Conflict,
                Err(ViewerAddError::Db) => ClusterResponse::Error("db".into()),
            },
            ClusterCommand::DeleteViewer {
                stream_id,
                viewer_id,
            } => {
                // The HTTP layer only pre-checks "not the last viewer" before
                // proposing this command, so two concurrent last-viewer deletes
                // submitted through different nodes can both pass that check.
                // Raft serializes the actual applies, so recheck here — the
                // second one to apply must not leave the stream with zero
                // usable play keys.
                let viewers = match self.db.viewer_list_checked(stream_id) {
                    Ok(v) => v,
                    Err(e) => {
                        crate::log_error!("DeleteViewer fence: {e}");
                        return ClusterResponse::Error("db".into());
                    }
                };
                let would_remove_last =
                    viewers.len() == 1 && viewers.iter().any(|v| v.id == *viewer_id);
                if would_remove_last {
                    return ClusterResponse::Conflict;
                }
                // The default viewer row is created with the stream's own
                // play_key, which `streams.play_key` keeps advertising. The
                // HTTP layer pre-checks this too, but the check is not
                // serialized with this apply, so re-assert it here: deleting
                // that row would leave an advertised key that no longer
                // authorizes playback and can never be re-created.
                match self.db.stream_get(stream_id) {
                    crate::db::DbLookup::Ok(stream) => {
                        if viewers
                            .iter()
                            .any(|v| v.id == *viewer_id && v.play_key == stream.play_key)
                        {
                            crate::log_warn!(
                                "DeleteViewer fence: refusing to delete the default play key of \
                                 stream {stream_id}"
                            );
                            return ClusterResponse::Conflict;
                        }
                    }
                    crate::db::DbLookup::Missing => {}
                    crate::db::DbLookup::Failed => {
                        crate::log_error!("DeleteViewer fence: failed to load stream {stream_id}");
                        return ClusterResponse::Error("db".into());
                    }
                }
                match self.db.viewer_delete(stream_id, viewer_id) {
                    Some(true) => {
                        self.db.players_deactivate_for_viewer(viewer_id);
                        self.emit_effect(StateEffect::RevokeViewer(viewer_id.clone()));
                        ClusterResponse::Ok
                    }
                    Some(false) => ClusterResponse::NotFound,
                    None => ClusterResponse::Error("db".into()),
                }
            }
            ClusterCommand::SetApiToken { token } => match self.db.token_replace(token) {
                Ok(()) => {
                    self.emit_effect(StateEffect::ApiToken(token.clone()));
                    ClusterResponse::Ok
                }
                Err(e) => ClusterResponse::Error(e),
            },
            ClusterCommand::AcquireStreamOwner {
                stream_id,
                node_id,
                epoch,
                acquired_at,
            } => match self
                .db
                .stream_owner_acquire(stream_id, *node_id, *epoch, *acquired_at)
            {
                Ok(ep) => ClusterResponse::OwnerEpoch(ep),
                Err(crate::db::OwnerError::Conflict) => ClusterResponse::Conflict,
                Err(crate::db::OwnerError::NotFound) => ClusterResponse::NotFound,
                Err(crate::db::OwnerError::Db) => ClusterResponse::Error("db".into()),
            },
            ClusterCommand::ReleaseStreamOwner { stream_id, epoch } => {
                match self.db.stream_owner_release(stream_id, *epoch) {
                    // Idempotent: already released or epoch mismatch on follower catch-up.
                    Ok(_) => {
                        self.emit_effect(StateEffect::OwnershipChanged);
                        ClusterResponse::Ok
                    }
                    Err(OwnerError::Db) => ClusterResponse::Error("db".into()),
                    Err(OwnerError::Conflict) => ClusterResponse::Error("db".into()),
                    // stream_owner_release never actually returns NotFound (it
                    // only fails with Db), but OwnerError is shared with the
                    // acquire path so the match must stay exhaustive.
                    Err(OwnerError::NotFound) => ClusterResponse::Error("db".into()),
                }
            }
            ClusterCommand::ReleaseOwnersForNode { node_id, max_epoch } => {
                match self.db.stream_owners_release_for_node(*node_id, *max_epoch) {
                    Ok(_) => {
                        self.emit_effect(StateEffect::OwnershipChanged);
                        ClusterResponse::Ok
                    }
                    Err(OwnerError::Db) => ClusterResponse::Error("db".into()),
                    Err(OwnerError::Conflict) => ClusterResponse::Error("db".into()),
                    // Same rationale as ReleaseStreamOwner above.
                    Err(OwnerError::NotFound) => ClusterResponse::Error("db".into()),
                }
            }
            ClusterCommand::SeedFromStandalone {
                streams,
                viewers,
                delete_tokens,
                api_token,
                pending_delete_stream_ids,
            } => {
                // Bootstrap node already has these rows; Duplicate is expected.
                // Any other failure must surface so last_applied does not advance.
                // Seeded rows must keep the source row's delete identity: if
                // each replica generated its own random token, a fenced delete
                // would conflict on every node except the bootstrap node.
                let delete_tokens: std::collections::HashMap<String, String> =
                    delete_tokens.iter().cloned().collect();
                for s in streams {
                    // A seed entry written before the field existed has no
                    // token. Derive the same deterministic value the snapshot
                    // install uses, so a log-replayed node and a
                    // snapshot-restored node still agree.
                    let token = delete_tokens
                        .get(&s.id)
                        .cloned()
                        .unwrap_or_else(|| crate::db::legacy_delete_token(&s.id, &s.publish_key));
                    match self.db.stream_insert_only_with_token(s, Some(&token)) {
                        Ok(()) | Err(StreamAddError::Duplicate) => {}
                        Err(StreamAddError::Db) => {
                            return ClusterResponse::Error(
                                "stream_insert_only failed during SeedFromStandalone".into(),
                            );
                        }
                    }
                }
                for v in viewers {
                    match self.db.viewer_add(v) {
                        Ok(()) | Err(ViewerAddError::Duplicate) => {}
                        // Streams are seeded before viewers with
                        // `pending_delete` cleared, so an unavailable parent
                        // here means the seed data itself is inconsistent:
                        // fail rather than silently drop the viewer row.
                        Err(ViewerAddError::ParentUnavailable) | Err(ViewerAddError::Db) => {
                            return ClusterResponse::Error(
                                "viewer_add failed during SeedFromStandalone".into(),
                            );
                        }
                    }
                }
                if let Some(token) = api_token {
                    if let Err(e) = self.db.token_replace(token) {
                        return ClusterResponse::Error(e);
                    }
                    self.emit_effect(StateEffect::ApiToken(token.clone()));
                }
                // A standalone DB can hold streams left mid-delete; replicate
                // that state so followers mark them pending too and
                // FinalizeDeleteStream can complete instead of leaving a
                // disabled ghost stream behind.
                for stream_id in pending_delete_stream_ids {
                    if self.db.stream_disable(stream_id).is_none() {
                        return ClusterResponse::Error(
                            "stream_disable failed during SeedFromStandalone".into(),
                        );
                    }
                    // Mirror BeginDeleteStream: kick local sessions and stop
                    // advertising the stream so the leader can finalize.
                    self.emit_effect(StateEffect::DrainStream(stream_id.clone()));
                }
                ClusterResponse::Ok
            }
            ClusterCommand::SetClusterId { id } => match self.db.setting_set("cluster_id", id) {
                Ok(()) => ClusterResponse::Ok,
                Err(e) => ClusterResponse::Error(e),
            },
        }
    }

    /// `last_applied` is passed in rather than read here so the caller can pin
    /// one `last_applied` acquisition across both this row read and the index
    /// it records as `last_applied_index`; see `build_snapshot`.
    fn build_app_snapshot(&self, last_applied: Option<LogId>) -> Result<AppSnapshot, String> {
        let (streams, viewers, owners, api_token, cluster_id, pending_delete_stream_ids) =
            self.db.read_replicated_snapshot()?;
        let delete_tokens = self
            .db
            .stream_delete_tokens_result()
            .map_err(|e| e.to_string())?;
        Ok(AppSnapshot {
            streams,
            viewers,
            owners,
            api_token,
            cluster_id,
            last_applied_index: last_applied.map(|l| l.index),
            pending_delete_stream_ids,
            delete_tokens,
        })
    }

    fn install_app_snapshot(&self, snap: &AppSnapshot) -> Result<(), String> {
        // Everything below runs inside one locked connection + one transaction
        // so a concurrently running RTMP connection on this node can never
        // observe a torn state: streams/local sessions deleted but not yet
        // reinserted, or a captured pre-delete session row reinserted after
        // (and overwriting) a legitimate concurrent update. `Db::with_conn`
        // holds the connection mutex for the whole closure, which is what
        // actually provides that exclusion — every other `db.rs` accessor
        // goes through the same mutex.
        //
        // Side effects collected here are emitted after commit so the RTMP
        // poll loop drains/revokes in-memory sessions that SQLite no longer
        // (or no longer fully) authorizes.
        let (revoke_viewers, drain_streams, dropped_player_viewers) = self.db.with_conn(|conn| -> Result<(Vec<String>, Vec<String>, Vec<String>), String> {
            let mut revoke_viewers = Vec::new();
            let mut drain_streams = Vec::new();
            // Active player rows whose parent stream or viewer didn't
            // survive the snapshot are skipped below rather than
            // reinserted (see the `local_players` loop) — permanently
            // dropped from `players`, not just deactivated. Track them so
            // `active_player_counts` (Db's in-memory viewer session
            // counter) can be resynced after commit; otherwise it would
            // keep counting a session whose row no longer exists.
            let mut dropped_player_viewers = Vec::new();
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;

            // Snapshot local session children before deleting `streams` — FK
            // CASCADE would otherwise wipe publishers/players/stats_samples.
            let mut stmt = tx
                .prepare(
                    "SELECT id,stream_id,app,stream_name,video_codec,audio_codec,\
                     video_width,video_height,fps,audio_sample_rate,audio_channels,\
                     bytes_in,bitrate_kbps,rtt_ms,connected_at,active FROM publishers",
                )
                .map_err(|e| e.to_string())?;
            let local_pubs: Vec<crate::db::Publisher> = stmt
                .query_map([], |row| {
                    Ok(crate::db::Publisher {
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
                        bytes_in: u64::try_from(row.get::<_, i64>(11)?).unwrap_or(0),
                        bitrate_kbps: row.get(12)?,
                        rtt_ms: row.get(13)?,
                        connected_at: row.get(14)?,
                        active: row.get(15)?,
                    })
                })
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            drop(stmt);

            let mut stmt = tx
                .prepare(
                    "SELECT id,stream_id,viewer_id,app,stream_name,bytes_out,\
                     bitrate_kbps,rtt_ms,connected_at,active FROM players",
                )
                .map_err(|e| e.to_string())?;
            let local_players: Vec<crate::db::Player> = stmt
                .query_map([], |row| {
                    Ok(crate::db::Player {
                        id: row.get(0)?,
                        stream_id: row.get(1)?,
                        viewer_id: row.get(2)?,
                        app: row.get(3)?,
                        stream_name: row.get(4)?,
                        bytes_out: u64::try_from(row.get::<_, i64>(5)?).unwrap_or(0),
                        bitrate_kbps: row.get(6)?,
                        rtt_ms: row.get(7)?,
                        connected_at: row.get(8)?,
                        active: row.get(9)?,
                    })
                })
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            drop(stmt);

            let mut stmt = tx
                .prepare(
                    "SELECT stream_id,bitrate_in_kbps,fps,width,height,video_codec,\
                     audio_codec,player_count,ts FROM stats_samples",
                )
                .map_err(|e| e.to_string())?;
            let local_stats: Vec<crate::db::StatSample> = stmt
                .query_map([], |row| {
                    Ok(crate::db::StatSample {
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
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            drop(stmt);

            // Only wipe durable replicated tables.
            tx.execute_batch(
                "DELETE FROM stream_owners;
                 DELETE FROM stream_viewers;
                 DELETE FROM streams;",
            )
            .map_err(|e| e.to_string())?;
            for s in &snap.streams {
                tx.execute(
                    "INSERT INTO streams (id,name,app,publish_key,play_key,stats_key,enabled,created_at) \
                     VALUES (?,?,?,?,?,?,?,?)",
                    params![
                        s.id,
                        s.name,
                        s.app,
                        s.publish_key,
                        s.play_key,
                        s.stats_key,
                        s.enabled,
                        s.created_at,
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            // Restore the replicated delete identities, then derive a stable
            // value for rows from a snapshot written before the field existed.
            for (id, token) in &snap.delete_tokens {
                tx.execute(
                    "UPDATE streams SET delete_token=? WHERE id=?",
                    params![token, id],
                )
                .map_err(|e| e.to_string())?;
            }
            let missing_tokens: Vec<(String, String)> = {
                let mut stmt = tx
                    .prepare("SELECT id, publish_key FROM streams WHERE delete_token=''")
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|e| e.to_string())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?
            };
            for (id, publish_key) in missing_tokens {
                tx.execute(
                    "UPDATE streams SET delete_token=? WHERE id=?",
                    params![crate::db::legacy_delete_token(&id, &publish_key), id],
                )
                .map_err(|e| e.to_string())?;
            }
            for stream_id in &snap.pending_delete_stream_ids {
                tx.execute(
                    "UPDATE streams SET pending_delete=1 WHERE id=?",
                    params![stream_id],
                )
                .map_err(|e| e.to_string())?;
                // Mirror BeginDeleteStream: lagging nodes that install a
                // snapshot taken mid-delete must populate deleted_streams so
                // local sessions are kicked and heartbeats stop advertising
                // them (otherwise the leader waits forever to finalize).
                drain_streams.push(stream_id.clone());
            }
            // Viewers must be reinserted before local player rows are
            // reconsidered below, so the players loop can check that a
            // player's viewer_id actually survived the snapshot (and not
            // just its stream) before preserving it.
            for v in &snap.viewers {
                tx.execute(
                    "INSERT INTO stream_viewers (id,stream_id,name,play_key,enabled,created_at) \
                     VALUES (?,?,?,?,?,?)",
                    params![
                        v.id,
                        v.stream_id,
                        v.name,
                        v.play_key,
                        v.enabled,
                        v.created_at,
                    ],
                )
                .map_err(|e| e.to_string())?;
            }

            // Reinsert local session rows whose parent stream survived the snapshot.
            for p in &local_pubs {
                let keep: bool = tx
                    .query_row(
                        "SELECT 1 FROM streams WHERE id=?",
                        params![p.stream_id],
                        |_| Ok(true),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?
                    .unwrap_or(false);
                if !keep {
                    // Fully deleted streams are absent from pending_delete_ids;
                    // still drain the live RTMP publisher socket.
                    drain_streams.push(p.stream_id.clone());
                    continue;
                }
                let bytes_in = i64::try_from(p.bytes_in).unwrap_or(i64::MAX);
                tx.execute(
                    "INSERT INTO publishers \
                     (id,stream_id,app,stream_name,video_codec,audio_codec,video_width,\
                      video_height,fps,audio_sample_rate,audio_channels,bytes_in,\
                      bitrate_kbps,rtt_ms,connected_at,active) \
                     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    params![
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
                        p.active,
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            for p in &local_players {
                let stream_keep: bool = tx
                    .query_row(
                        "SELECT 1 FROM streams WHERE id=?",
                        params![p.stream_id],
                        |_| Ok(true),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?
                    .unwrap_or(false);
                // A viewer deleted through the snapshot (e.g. a concurrent
                // DeleteViewer that committed before this snapshot) must not
                // let its still-connected player session survive reinsertion
                // — that would keep a revoked play key authenticated and
                // relaying media until the connection happens to drop.
                let viewer_keep: bool = tx
                    .query_row(
                        "SELECT 1 FROM stream_viewers WHERE id=?",
                        params![p.viewer_id],
                        |_| Ok(true),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?
                    .unwrap_or(false);
                if !stream_keep || !viewer_keep {
                    // Skipping the SQLite row is not enough — DbRtmpBridge may
                    // still hold the authenticated socket. RevokeViewer makes
                    // the RTMP poll loop kick it; DrainStream covers a stream
                    // that the snapshot fully removed.
                    if !stream_keep {
                        drain_streams.push(p.stream_id.clone());
                    } else if !viewer_keep {
                        revoke_viewers.push(p.viewer_id.clone());
                    }
                    if p.active {
                        dropped_player_viewers.push(p.viewer_id.clone());
                    }
                    continue;
                }
                let bytes_out = i64::try_from(p.bytes_out).unwrap_or(i64::MAX);
                tx.execute(
                    "INSERT INTO players \
                     (id,stream_id,viewer_id,app,stream_name,bytes_out,bitrate_kbps,\
                      rtt_ms,connected_at,active) \
                     VALUES (?,?,?,?,?,?,?,?,?,?)",
                    params![
                        p.id,
                        p.stream_id,
                        p.viewer_id,
                        p.app,
                        p.stream_name,
                        bytes_out,
                        p.bitrate_kbps,
                        p.rtt_ms,
                        p.connected_at,
                        p.active,
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            for s in &local_stats {
                let keep: bool = tx
                    .query_row(
                        "SELECT 1 FROM streams WHERE id=?",
                        params![s.stream_id],
                        |_| Ok(true),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?
                    .unwrap_or(false);
                if !keep {
                    continue;
                }
                tx.execute(
                    "INSERT INTO stats_samples \
                     (stream_id,bitrate_in_kbps,fps,width,height,video_codec,\
                      audio_codec,player_count,ts) \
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
                        s.ts,
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            for o in &snap.owners {
                tx.execute(
                    "INSERT INTO stream_owners(stream_id, owner_node_id, epoch, acquired_at) \
                     VALUES (?,?,?,?)",
                    params![
                        o.stream_id,
                        o.owner_node_id as i64,
                        o.epoch as i64,
                        o.acquired_at,
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            if let Some(token) = &snap.api_token {
                tx.execute(
                    "INSERT INTO settings(key, val) VALUES('api_token', ?) \
                     ON CONFLICT(key) DO UPDATE SET val=excluded.val",
                    params![token],
                )
                .map_err(|e| e.to_string())?;
            } else {
                // Snapshot without api_token must clear a follower's stale bearer,
                // not leave the previous settings row intact.
                tx.execute("DELETE FROM settings WHERE key='api_token'", [])
                    .map_err(|e| e.to_string())?;
            }
            if let Some(cid) = &snap.cluster_id {
                tx.execute(
                    "INSERT INTO settings(key, val) VALUES('cluster_id', ?) \
                     ON CONFLICT(key) DO UPDATE SET val=excluded.val",
                    params![cid],
                )
                .map_err(|e| e.to_string())?;
            }
            // Do not DELETE on None: `#[serde(default)]` makes a missing
            // legacy `cluster_id` field deserialize as None, and wiping the
            // row would erase this node's Raft identity on install.
            tx.commit().map_err(|e| e.to_string())?;
            Ok((revoke_viewers, drain_streams, dropped_player_viewers))
        })?;

        for stream_id in drain_streams {
            self.emit_effect(StateEffect::DrainStream(stream_id));
        }
        for viewer_id in revoke_viewers {
            self.emit_effect(StateEffect::RevokeViewer(viewer_id));
        }
        // Resync Db's in-memory active-viewer counter for every session
        // dropped above instead of reinserted — `players_deactivate_for_viewer`
        // zeroes it unconditionally, which is correct here even though the
        // SQLite row is already gone (its UPDATE just matches zero rows).
        for viewer_id in dropped_player_viewers {
            self.db.players_deactivate_for_viewer(&viewer_id);
        }
        // Always refresh in-memory token: Some installs the snap value, None clears.
        self.emit_effect(StateEffect::ApiToken(
            snap.api_token.clone().unwrap_or_default(),
        ));
        // Acquire/Release emit OwnershipChanged so process_state_effects can
        // refresh OwnershipTracker immediately; snapshot install must too,
        // including empty owner sets that clear prior rows — otherwise media
        // fencing retains stale epochs until the next heartbeat sync.
        self.emit_effect(StateEffect::OwnershipChanged);
        Ok(())
    }
}

fn log_id_ahead_of_boundary(current: Option<LogId>, boundary: Option<LogId>) -> bool {
    match (current, boundary) {
        (Some(c), Some(b)) => c > b,
        (Some(_), None) => true,
        _ => false,
    }
}

impl SqliteStateMachine {
    /// Apply and durably persist one committed Raft entry before acknowledging it.
    fn apply_one_entry(&self, entry: Entry) -> Result<ClusterResponse, io::Error> {
        // Apply first, then advance last_applied. Never persist_applied before
        // the command commits — a crash between would skip the mutation.
        match entry.payload {
            EntryPayload::Blank => {
                let _apply = self.apply_lock.lock();
                self.persist_applied_tx(entry.log_id, None)?;
                Ok(ClusterResponse::Ok)
            }
            EntryPayload::Normal(ref cmd) => {
                // `apply_lock` spans the commit and the index update together so a
                // concurrent `build_snapshot` (OpenRaft runs it on its own task)
                // can never read this command's rows under a stale index.
                let _apply = self.apply_lock.lock();
                let resp = match cmd {
                    ClusterCommand::AcquireStreamOwner {
                        stream_id,
                        node_id,
                        epoch: _,
                        acquired_at,
                    } => {
                        // Raft log index is cluster-wide monotonic — use it as
                        // the fencing epoch so release cannot recycle tokens.
                        let epoch = entry.log_id.index.max(1);
                        match self
                            .db
                            .stream_owner_acquire(stream_id, *node_id, epoch, *acquired_at)
                        {
                            Ok(ep) => {
                                self.emit_effect(StateEffect::OwnershipChanged);
                                ClusterResponse::OwnerEpoch(ep)
                            }
                            Err(crate::db::OwnerError::Conflict) => ClusterResponse::Conflict,
                            Err(crate::db::OwnerError::NotFound) => ClusterResponse::NotFound,
                            Err(crate::db::OwnerError::Db) => ClusterResponse::Error("db".into()),
                        }
                    }
                    ClusterCommand::ReleaseOwnersForNode { .. } => {
                        let index = entry.log_id.index.max(1);
                        match self.apply_command(cmd) {
                            // The apply index is the exact upper bound for
                            // every ownership row that existed when this
                            // release was appended; the caller uses it for
                            // a repair pass that cannot touch a later
                            // (rejoin) acquisition.
                            ClusterResponse::Ok => ClusterResponse::Released(index),
                            other => other,
                        }
                    }
                    other => self.apply_command(other),
                };
                // Any apply-time Error (not only the literal "db") must
                // fail the storage apply so last_applied does not advance
                // past a partially omitted mutation.
                if let ClusterResponse::Error(ref msg) = resp {
                    return Err(io::Error::other(msg.clone()));
                }
                // Command SQL already committed via Db helpers; persist index next.
                // Membership+index use a single tx; command+index cannot share a
                // conn with Db helpers (non-reentrant mutex) — order still safe:
                // lagging last_applied re-applies idempotently after crash.
                self.persist_applied_tx(entry.log_id, None)?;
                Ok(resp)
            }
            EntryPayload::Membership(ref mem) => {
                // Same lock as `apply`/`build_snapshot`/`install_snapshot`:
                // without it a concurrent builder could observe the new
                // membership log ID (persisted by `persist_applied_tx`)
                // while still cloning the previous membership, recording a
                // snapshot that restores the wrong voter set once that
                // entry is compacted.
                let _apply = self.apply_lock.lock();
                let stored = StoredMembership::new(Some(entry.log_id), mem.clone());
                let json =
                    serde_json::to_string(&stored).map_err(|e| io::Error::other(e.to_string()))?;
                self.persist_applied_tx(entry.log_id, Some(&json))?;
                *self.last_membership.lock() = stored;
                Ok(ClusterResponse::Ok)
            }
        }
    }

    #[cfg(test)]
    async fn apply(&mut self, entries: Vec<Entry>) -> Result<Vec<ClusterResponse>, io::Error> {
        entries
            .into_iter()
            .map(|entry| self.apply_one_entry(entry))
            .collect()
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SqliteStateMachine {
    type SnapshotData = SnapshotBuf;
    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        // Usually serialize outside apply_lock to keep apply latency low.
        // After repeated concurrent advances, hold the lock through encoding
        // so sustained writes cannot starve snapshot creation indefinitely.
        // Publication still checks last_applied under the same lock, ensuring
        // no snapshot is published behind the current durable state.
        const MAX_UNLOCKED_ATTEMPTS: usize = 2;
        let mut retries = 0;
        loop {
            let mut apply_guard = Some(self.apply_lock.lock());
            let (data, captured_applied, last_membership) = {
                let applied = *self.last_applied.lock();
                let data = self
                    .build_app_snapshot(applied)
                    .map_err(|e| io::Error::other(e.to_string()))?;
                (data, applied, self.last_membership.lock().clone())
            };
            if retries < MAX_UNLOCKED_ATTEMPTS {
                // Optimistic capture: release the lock for expensive encoding.
                apply_guard = None;
            }
            let bytes = serde_json::to_vec(&data).map_err(|e| io::Error::other(e.to_string()))?;
            let meta = SnapshotMeta {
                last_log_id: captured_applied,
                last_membership,
            };
            // In the bounded fallback this is the original capture lock:
            // nothing can apply between capture, encoding and publication.
            let _apply = apply_guard.unwrap_or_else(|| self.apply_lock.lock());
            if let Some(existing) = self.current_snapshot.lock().clone()
                && existing.meta.last_log_id > meta.last_log_id
            {
                // An install (or a newer build) superseded this snapshot while
                // it was being serialized. Return the newer one instead of
                // regressing the stored copies.
                return Ok(Snapshot {
                    meta: existing.meta,
                    snapshot: SnapshotBuf::new(existing.data),
                });
            }
            let current_applied = *self.last_applied.lock();
            if log_id_ahead_of_boundary(current_applied, meta.last_log_id) {
                retries += 1;
                continue;
            }
            *self.current_snapshot.lock() = Some(StoredSnapshot {
                meta: meta.clone(),
                data: bytes.clone(),
            });
            // Persist snapshot blob for crash recovery.
            let meta_json =
                serde_json::to_string(&meta).map_err(|e| io::Error::other(e.to_string()))?;
            self.db.with_conn(|conn| {
                conn.execute(
                    "INSERT INTO raft_snapshots(id, meta_json, data) VALUES(1, ?, ?) \
                     ON CONFLICT(id) DO UPDATE SET meta_json=excluded.meta_json, data=excluded.data",
                    params![meta_json, bytes],
                )
                .map_err(|e| io::Error::other(e.to_string()))?;
                Ok::<(), io::Error>(())
            })?;
            return Ok(Snapshot {
                meta,
                snapshot: SnapshotBuf::new(bytes),
            });
        }
    }
}

impl RaftStateMachine<TypeConfig> for SqliteStateMachine {
    type SnapshotData = SnapshotBuf;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        Ok((
            *self.last_applied.lock(),
            self.last_membership.lock().clone(),
        ))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<openraft::storage::EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + Send,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let response = self.apply_one_entry(entry)?;
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: SnapshotBuf,
    ) -> Result<(), io::Error> {
        // Same single-writer lock as `apply` and `build_snapshot`: OpenRaft
        // runs the snapshot builder on its own task while this installs, so
        // without it the builder could read the post-install rows while
        // recording the pre-install index and persist a snapshot whose
        // payload is ahead of its own log boundary.
        let _apply = self.apply_lock.lock();
        let data = snapshot.into_inner();
        let app: AppSnapshot =
            serde_json::from_slice(&data).map_err(|e| io::Error::other(e.to_string()))?;
        self.install_app_snapshot(&app)
            .map_err(|e| io::Error::other(e.to_string()))?;
        *self.last_membership.lock() = meta.last_membership.clone();
        // Persist both values in a single transaction (persist_applied_tx):
        // a crash between two separate writes here would leave the snapshot
        // boundary recorded with stale membership, and once logs through
        // that boundary are compacted, restart could resume with the wrong
        // voter set. When last_log_id is None, clear durable last_applied in
        // the same transaction so a prior high index cannot survive restart.
        let membership_json = serde_json::to_string(&meta.last_membership)
            .map_err(|e| io::Error::other(e.to_string()))?;
        if let Some(log_id) = meta.last_log_id {
            self.persist_applied_tx(log_id, Some(&membership_json))?;
        } else {
            self.db.with_conn(|conn| {
                let tx = conn
                    .unchecked_transaction()
                    .map_err(|e| io::Error::other(e.to_string()))?;
                tx.execute(
                    "INSERT INTO raft_meta(key,val) VALUES('last_membership',?) \
                     ON CONFLICT(key) DO UPDATE SET val=excluded.val",
                    params![membership_json],
                )
                .map_err(|e| io::Error::other(e.to_string()))?;
                tx.execute("DELETE FROM raft_meta WHERE key='last_applied'", [])
                    .map_err(|e| io::Error::other(e.to_string()))?;
                tx.commit().map_err(|e| io::Error::other(e.to_string()))?;
                Ok::<(), io::Error>(())
            })?;
            *self.last_applied.lock() = None;
        }
        *self.current_snapshot.lock() = Some(StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        });
        // Persist the received snapshot the same way build_snapshot() does —
        // otherwise a restart before this node next builds its own snapshot
        // would lose it even though last_applied already records the newer
        // boundary and the corresponding logs may already be compacted,
        // leaving this node unable to supply a lagging peer's recovery point.
        let meta_json = serde_json::to_string(meta).map_err(|e| io::Error::other(e.to_string()))?;
        self.db.with_conn(|conn| {
            conn.execute(
                "INSERT INTO raft_snapshots(id, meta_json, data) VALUES(1, ?, ?) \
                 ON CONFLICT(id) DO UPDATE SET meta_json=excluded.meta_json, data=excluded.data",
                params![meta_json, data],
            )
            .map_err(|e| io::Error::other(e.to_string()))?;
            Ok::<(), io::Error>(())
        })?;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        if let Some(snap) = self.current_snapshot.lock().clone() {
            let cached = SnapshotBuf::new(snap.data);
            return Ok(Some(Snapshot {
                meta: snap.meta,
                snapshot: cached,
            }));
        }
        // Try load from DB. A genuine read failure (I/O, corruption,
        // row-decoding) must not be swallowed into "no snapshot" — that
        // would make OpenRaft believe recovery data is absent instead of
        // surfacing the underlying storage failure.
        let loaded = self
            .db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT meta_json, data FROM raft_snapshots WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
                )
                .optional()
            })
            .map_err(|e| io::Error::other(e.to_string()))?;
        if let Some((meta_json, data)) = loaded {
            let meta: SnapshotMeta =
                serde_json::from_str(&meta_json).map_err(|e| io::Error::other(e.to_string()))?;
            *self.current_snapshot.lock() = Some(StoredSnapshot {
                meta: meta.clone(),
                data: data.clone(),
            });
            return Ok(Some(Snapshot {
                meta,
                snapshot: SnapshotBuf::new(data),
            }));
        }
        Ok(None)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

impl SnapshotReceiverFactory<TypeConfig> for SqliteStateMachine {
    type SnapshotReceiver = SnapshotBuf;

    async fn begin_receiving_snapshot(&mut self) -> Result<Self::SnapshotReceiver, io::Error> {
        Ok(SnapshotBuf::default())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::Ordering;
    use std::sync::mpsc::Receiver;

    use openraft::impls::leader_id_adv::LeaderId as CommittedLeaderId;
    use openraft::vote::RaftLeaderId;
    use openraft::{BasicNode, Membership};

    use super::*;
    use crate::db::{Player, Publisher, StatSample, Stream, StreamViewer};

    fn key(prefix: &str, id: &str) -> String {
        format!("{prefix}_{id:x<32}")
    }

    fn stream(id: &str) -> Stream {
        Stream {
            id: id.into(),
            name: format!("name-{id}"),
            app: "live".into(),
            publish_key: key("pub", id),
            play_key: key("play", id),
            stats_key: key("stat", id),
            enabled: true,
            created_at: 1,
        }
    }

    fn default_viewer(s: &Stream) -> StreamViewer {
        StreamViewer {
            id: format!("v-{}", s.id),
            stream_id: s.id.clone(),
            name: "Player 1".into(),
            play_key: s.play_key.clone(),
            enabled: true,
            created_at: 1,
        }
    }

    fn extra_viewer(stream_id: &str, id: &str) -> StreamViewer {
        StreamViewer {
            id: id.into(),
            stream_id: stream_id.into(),
            name: id.into(),
            play_key: key("pk", id),
            enabled: true,
            created_at: 2,
        }
    }

    fn log_id(index: u64) -> LogId {
        LogId::new(CommittedLeaderId::new(1, 1), index)
    }

    #[test]
    fn log_id_ahead_of_boundary_orders_optional_log_ids() {
        assert!(!log_id_ahead_of_boundary(None, None));
        assert!(log_id_ahead_of_boundary(Some(log_id(3)), None));
        assert!(!log_id_ahead_of_boundary(None, Some(log_id(1))));
        assert!(!log_id_ahead_of_boundary(Some(log_id(2)), Some(log_id(2))));
        assert!(log_id_ahead_of_boundary(Some(log_id(3)), Some(log_id(2))));
        assert!(!log_id_ahead_of_boundary(Some(log_id(2)), Some(log_id(3))));
    }

    fn normal(index: u64, cmd: ClusterCommand) -> Entry {
        Entry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(cmd),
        }
    }

    fn membership(voters: &[u64]) -> Membership<u64, BasicNode> {
        let nodes: BTreeMap<u64, BasicNode> = voters
            .iter()
            .map(|id| {
                (
                    *id,
                    BasicNode {
                        addr: format!("127.0.0.1:{}", 7000 + id),
                    },
                )
            })
            .collect();
        Membership::new(vec![voters.iter().copied().collect::<BTreeSet<_>>()], nodes)
            .expect("valid test membership")
    }

    fn sm_with_effects() -> (SqliteStateMachine, Receiver<StateEffect>) {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let sm = SqliteStateMachine::new(db).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        sm.set_effects_tx(tx);
        (sm, rx)
    }

    fn drain(rx: &Receiver<StateEffect>) -> Vec<StateEffect> {
        rx.try_iter().collect()
    }

    fn exec(sm: &SqliteStateMachine, sql: &str) {
        sm.db().with_conn(|c| c.execute_batch(sql)).unwrap();
    }

    /// Apply one command through the Raft apply path, returning its response.
    async fn apply_one(
        sm: &mut SqliteStateMachine,
        index: u64,
        cmd: ClusterCommand,
    ) -> Result<ClusterResponse, io::Error> {
        sm.apply(vec![normal(index, cmd)])
            .await
            .map(|mut v| v.pop().unwrap())
    }

    fn create(s: &Stream) -> ClusterCommand {
        ClusterCommand::CreateStream {
            stream: s.clone(),
            default_viewer: default_viewer(s),
            delete_token: String::new(),
        }
    }

    #[tokio::test]
    async fn fresh_state_machine_has_no_applied_state() {
        let (mut sm, _rx) = sm_with_effects();
        let (applied, mem) = sm.applied_state().await.unwrap();
        assert!(applied.is_none());
        assert!(mem.log_id().is_none());
        assert_eq!(sm.last_membership().membership().nodes().count(), 0);
        assert!(sm.get_current_snapshot().await.unwrap().is_none());
        let cursor = sm.begin_receiving_snapshot().await.unwrap();
        assert!(cursor.get_ref().is_empty());
    }

    #[tokio::test]
    async fn blank_and_membership_entries_persist_and_reload() {
        let (mut sm, _rx) = sm_with_effects();
        let resp = sm
            .apply(vec![
                Entry {
                    log_id: log_id(1),
                    payload: EntryPayload::Blank,
                },
                Entry {
                    log_id: log_id(2),
                    payload: EntryPayload::Membership(membership(&[1, 2])),
                },
            ])
            .await
            .unwrap();
        assert_eq!(resp, vec![ClusterResponse::Ok, ClusterResponse::Ok]);
        let (applied, mem) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(mem.log_id(), &Some(log_id(2)));
        let voters: Vec<u64> = mem.membership().voter_ids().collect();
        assert_eq!(voters, vec![1, 2]);

        // A new state machine over the same DB restores both values.
        let mut reopened = SqliteStateMachine::new(Arc::clone(sm.db())).unwrap();
        let (applied2, mem2) = reopened.applied_state().await.unwrap();
        assert_eq!(applied2, Some(log_id(2)));
        assert_eq!(mem2, mem);
    }

    #[test]
    fn corrupt_persisted_meta_fails_construction() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        db.with_conn(|c| {
            c.execute(
                "INSERT INTO raft_meta(key,val) VALUES('last_applied','not json')",
                [],
            )
        })
        .unwrap();
        assert!(SqliteStateMachine::new(Arc::clone(&db)).is_err());

        let db = Arc::new(Db::open(":memory:").unwrap());
        db.with_conn(|c| {
            c.execute(
                "INSERT INTO raft_meta(key,val) VALUES('last_membership','{bad')",
                [],
            )
        })
        .unwrap();
        assert!(SqliteStateMachine::new(db).is_err());
    }

    #[test]
    fn missing_meta_table_fails_construction() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        db.with_conn(|c| c.execute_batch("DROP TABLE raft_meta"))
            .unwrap();
        assert!(SqliteStateMachine::new(Arc::clone(&db)).is_err());
        assert!(SqliteStateMachine::load_last_membership(&db).is_err());
    }

    #[tokio::test]
    async fn set_stream_enabled_preserves_pending_delete_on_request() {
        let (mut sm, _rx) = sm_with_effects();
        let s = stream("keep");
        assert_eq!(
            apply_one(&mut sm, 1, create(&s)).await.unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(
            apply_one(
                &mut sm,
                2,
                ClusterCommand::BeginDeleteStream {
                    id: "keep".into(),
                    expected_created_at: None,
                    expected_delete_token: None,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().stream_pending_delete("keep"), Some(true));

        // The delete fallback disables the row without clearing the marker a
        // restart needs to finish the accepted delete.
        assert_eq!(
            apply_one(
                &mut sm,
                3,
                ClusterCommand::SetStreamEnabled {
                    id: "keep".into(),
                    enabled: false,
                    preserve_pending_delete: true,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().stream_pending_delete("keep"), Some(true));

        // Every other caller still clears it.
        assert_eq!(
            apply_one(
                &mut sm,
                4,
                ClusterCommand::SetStreamEnabled {
                    id: "keep".into(),
                    enabled: false,
                    preserve_pending_delete: false,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().stream_pending_delete("keep"), Some(false));
    }

    #[tokio::test]
    async fn stream_lifecycle_commands_and_effects() {
        let (mut sm, rx) = sm_with_effects();
        let s = stream("s1");
        assert_eq!(
            apply_one(&mut sm, 1, create(&s)).await.unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(
            apply_one(&mut sm, 2, create(&s)).await.unwrap(),
            ClusterResponse::Duplicate
        );
        assert_eq!(sm.db().viewer_list("s1").len(), 1);

        // Disable / re-enable, and a missing stream is an idempotent NotFound.
        assert_eq!(
            apply_one(
                &mut sm,
                3,
                ClusterCommand::SetStreamEnabled {
                    id: "s1".into(),
                    enabled: false,
                    preserve_pending_delete: false,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(
            apply_one(
                &mut sm,
                4,
                ClusterCommand::SetStreamEnabled {
                    id: "missing".into(),
                    enabled: true,
                    preserve_pending_delete: false,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::NotFound
        );

        // Finalize on a live (non-pending) stream is a Conflict; on a missing
        // stream NotFound.
        assert_eq!(
            apply_one(
                &mut sm,
                5,
                ClusterCommand::FinalizeDeleteStream { id: "s1".into() }
            )
            .await
            .unwrap(),
            ClusterResponse::Conflict
        );
        assert_eq!(
            apply_one(
                &mut sm,
                6,
                ClusterCommand::FinalizeDeleteStream { id: "nope".into() }
            )
            .await
            .unwrap(),
            ClusterResponse::NotFound
        );
        assert_eq!(
            apply_one(
                &mut sm,
                7,
                ClusterCommand::BeginDeleteStream {
                    id: "nope".into(),
                    expected_created_at: None,
                    expected_delete_token: None,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::NotFound
        );
        assert!(drain(&rx).is_empty());

        assert_eq!(
            apply_one(
                &mut sm,
                8,
                ClusterCommand::BeginDeleteStream {
                    id: "s1".into(),
                    expected_created_at: None,
                    expected_delete_token: None,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().stream_pending_delete("s1"), Some(true));
        assert!(matches!(
            drain(&rx).as_slice(),
            [StateEffect::DrainStream(id)] if id == "s1"
        ));
        assert_eq!(
            apply_one(
                &mut sm,
                9,
                ClusterCommand::FinalizeDeleteStream { id: "s1".into() }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert!(matches!(
            sm.db().stream_get("s1"),
            crate::db::DbLookup::Missing
        ));
        assert!(matches!(
            drain(&rx).as_slice(),
            [StateEffect::ClearDrainStream(id)] if id == "s1"
        ));
        let (applied, _) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(9)));
    }

    #[tokio::test]
    async fn viewer_commands_and_last_viewer_guard() {
        let (mut sm, rx) = sm_with_effects();
        let s = stream("sv");
        apply_one(&mut sm, 1, create(&s)).await.unwrap();
        let dv = default_viewer(&s);

        // Deleting the only viewer must be refused.
        assert_eq!(
            apply_one(
                &mut sm,
                2,
                ClusterCommand::DeleteViewer {
                    stream_id: "sv".into(),
                    viewer_id: dv.id.clone()
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Conflict
        );

        let v2 = extra_viewer("sv", "v2");
        assert_eq!(
            apply_one(
                &mut sm,
                3,
                ClusterCommand::CreateViewer { viewer: v2.clone() }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(
            apply_one(
                &mut sm,
                4,
                ClusterCommand::DeleteViewer {
                    stream_id: "sv".into(),
                    viewer_id: dv.id.clone(),
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Conflict,
            "the default viewer holds streams.play_key and must not be deleted"
        );
        assert_eq!(
            apply_one(
                &mut sm,
                5,
                ClusterCommand::CreateViewer { viewer: v2.clone() }
            )
            .await
            .unwrap(),
            ClusterResponse::Duplicate
        );
        assert_eq!(
            apply_one(
                &mut sm,
                6,
                ClusterCommand::DeleteViewer {
                    stream_id: "sv".into(),
                    viewer_id: "ghost".into()
                }
            )
            .await
            .unwrap(),
            ClusterResponse::NotFound
        );
        assert_eq!(
            apply_one(
                &mut sm,
                7,
                ClusterCommand::DeleteViewer {
                    stream_id: "sv".into(),
                    viewer_id: "v2".into()
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert!(matches!(
            drain(&rx).as_slice(),
            [StateEffect::RevokeViewer(id)] if id == "v2"
        ));
        assert_eq!(sm.db().viewer_list("sv").len(), 1);
    }

    #[tokio::test]
    async fn create_viewer_after_begin_delete_conflicts() {
        let (mut sm, _rx) = sm_with_effects();
        let s = stream("sd");
        apply_one(&mut sm, 1, create(&s)).await.unwrap();

        // The delete flow's first step disables the parent and marks it
        // `pending_delete=1` while RTMP sessions drain.
        assert_eq!(sm.db().stream_disable("sd"), Some(true));
        assert_eq!(sm.db().stream_pending_delete("sd"), Some(true));

        // A CreateViewer ordered after BeginDeleteStream must not resurrect a
        // play key on the mid-delete stream: the parent-guarded insert reports
        // ParentUnavailable, which maps to Conflict.
        assert_eq!(
            apply_one(
                &mut sm,
                2,
                ClusterCommand::CreateViewer {
                    viewer: extra_viewer("sd", "v-del")
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Conflict
        );
        // Only the default viewer remains; nothing was inserted.
        assert_eq!(sm.db().viewer_list("sd").len(), 1);
    }

    #[tokio::test]
    async fn token_and_cluster_id_commands() {
        let (mut sm, rx) = sm_with_effects();
        assert_eq!(
            apply_one(
                &mut sm,
                1,
                ClusterCommand::SetApiToken {
                    token: "tok-1".into()
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().token_get().unwrap().as_deref(), Some("tok-1"));
        assert!(matches!(
            drain(&rx).as_slice(),
            [StateEffect::ApiToken(t)] if t == "tok-1"
        ));
        assert_eq!(
            apply_one(
                &mut sm,
                2,
                ClusterCommand::SetClusterId { id: "cid".into() }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().setting_get("cluster_id").as_deref(), Some("cid"));
    }

    #[tokio::test]
    async fn begin_delete_with_a_stale_identity_keeps_the_replacement() {
        let (mut sm, rx) = sm_with_effects();
        apply_one(&mut sm, 1, create(&stream("rep"))).await.unwrap();
        drain(&rx);
        let original = match sm.db().stream_get("rep") {
            crate::db::DbLookup::Ok(stream) => stream.created_at,
            _ => panic!("stream missing"),
        };
        // A retried begin-delete still carrying the old row identity must not
        // disable a replacement that reused the id.
        assert_eq!(
            apply_one(
                &mut sm,
                2,
                ClusterCommand::BeginDeleteStream {
                    id: "rep".into(),
                    expected_created_at: Some(original + 1),
                    expected_delete_token: None,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Conflict
        );
        assert_eq!(sm.db().stream_pending_delete("rep"), Some(false));
        assert!(drain(&rx).is_empty());
        // The identity the delete was accepted for still applies.
        assert_eq!(
            apply_one(
                &mut sm,
                3,
                ClusterCommand::BeginDeleteStream {
                    id: "rep".into(),
                    expected_created_at: Some(original),
                    expected_delete_token: None,
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(sm.db().stream_pending_delete("rep"), Some(true));
    }

    #[tokio::test]
    async fn ownership_commands_use_log_index_as_epoch() {
        let (mut sm, rx) = sm_with_effects();
        apply_one(&mut sm, 1, create(&stream("o1"))).await.unwrap();
        apply_one(&mut sm, 2, create(&stream("o2"))).await.unwrap();

        let acquire = |stream_id: &str, node_id: u64| ClusterCommand::AcquireStreamOwner {
            stream_id: stream_id.into(),
            node_id,
            epoch: 999,
            acquired_at: 5,
        };
        // Epoch is the log index, not the proposed value.
        assert_eq!(
            apply_one(&mut sm, 7, acquire("o1", 1)).await.unwrap(),
            ClusterResponse::OwnerEpoch(7)
        );
        assert!(matches!(
            drain(&rx).as_slice(),
            [StateEffect::OwnershipChanged]
        ));
        assert_eq!(
            apply_one(&mut sm, 8, acquire("o1", 2)).await.unwrap(),
            ClusterResponse::Conflict
        );
        assert_eq!(
            apply_one(&mut sm, 9, acquire("missing", 1)).await.unwrap(),
            ClusterResponse::NotFound
        );
        assert_eq!(
            apply_one(&mut sm, 10, acquire("o2", 1)).await.unwrap(),
            ClusterResponse::OwnerEpoch(10)
        );
        drain(&rx);

        // Release with a stale epoch is idempotent Ok and leaves the row.
        assert_eq!(
            apply_one(
                &mut sm,
                11,
                ClusterCommand::ReleaseStreamOwner {
                    stream_id: "o1".into(),
                    epoch: 1
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert!(sm.db().stream_owner_get("o1").is_some());
        assert_eq!(
            apply_one(
                &mut sm,
                12,
                ClusterCommand::ReleaseStreamOwner {
                    stream_id: "o1".into(),
                    epoch: 7
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Ok
        );
        assert!(sm.db().stream_owner_get("o1").is_none());
        assert_eq!(
            apply_one(
                &mut sm,
                13,
                ClusterCommand::ReleaseOwnersForNode {
                    node_id: 1,
                    max_epoch: u64::MAX
                }
            )
            .await
            .unwrap(),
            ClusterResponse::Released(13)
        );
        assert!(sm.db().stream_owner_list().is_empty());
        // Every release apply (even the stale-epoch no-op) refreshes owners.
        let effects = drain(&rx);
        assert_eq!(effects.len(), 3);
        assert!(
            effects
                .iter()
                .all(|e| matches!(e, StateEffect::OwnershipChanged))
        );
    }

    #[test]
    fn release_owners_for_node_is_epoch_fenced() {
        let (sm, _rx) = sm_with_effects();
        let s = stream("fenced");
        assert_eq!(sm.apply_command(&create(&s)), ClusterResponse::Ok);
        assert_eq!(
            sm.apply_command(&ClusterCommand::AcquireStreamOwner {
                stream_id: "fenced".into(),
                node_id: 5,
                epoch: 4,
                acquired_at: 1,
            }),
            ClusterResponse::OwnerEpoch(4)
        );
        // A retried cleanup fenced at epoch 4 releases the captured row.
        assert_eq!(
            sm.apply_command(&ClusterCommand::ReleaseOwnersForNode {
                node_id: 5,
                max_epoch: 4,
            }),
            ClusterResponse::Ok
        );
        assert!(sm.db().stream_owner_get("fenced").is_none());

        // The same node re-acquires the stream with a newer epoch; an earlier
        // fenced retry must not delete the fresh row.
        assert_eq!(
            sm.apply_command(&ClusterCommand::AcquireStreamOwner {
                stream_id: "fenced".into(),
                node_id: 5,
                epoch: 9,
                acquired_at: 2,
            }),
            ClusterResponse::OwnerEpoch(9)
        );
        assert_eq!(
            sm.apply_command(&ClusterCommand::ReleaseOwnersForNode {
                node_id: 5,
                max_epoch: 4,
            }),
            ClusterResponse::Ok
        );
        assert!(
            sm.db().stream_owner_get("fenced").is_some(),
            "a fenced retry must leave a newer acquisition alone"
        );
    }

    #[test]
    fn apply_command_acquire_path_keeps_proposed_epoch() {
        // `apply` special-cases AcquireStreamOwner; the generic apply_command
        // arm (used only when called directly) stores the proposed epoch.
        let (sm, _rx) = sm_with_effects();
        let s = stream("ac");
        assert_eq!(sm.apply_command(&create(&s)), ClusterResponse::Ok);
        let cmd = |node_id| ClusterCommand::AcquireStreamOwner {
            stream_id: "ac".into(),
            node_id,
            epoch: 42,
            acquired_at: 1,
        };
        assert_eq!(sm.apply_command(&cmd(1)), ClusterResponse::OwnerEpoch(42));
        assert_eq!(sm.apply_command(&cmd(2)), ClusterResponse::Conflict);
        assert_eq!(
            sm.apply_command(&ClusterCommand::AcquireStreamOwner {
                stream_id: "none".into(),
                node_id: 1,
                epoch: 1,
                acquired_at: 1,
            }),
            ClusterResponse::NotFound
        );
        exec(&sm, "DROP TABLE stream_owners");
        assert_eq!(
            sm.apply_command(&cmd(1)),
            ClusterResponse::Error("db".into())
        );
    }

    #[tokio::test]
    async fn seed_from_standalone_tolerates_duplicates_and_marks_pending() {
        let (mut sm, rx) = sm_with_effects();
        let a = stream("a");
        let b = stream("b");
        // `a` already exists locally (bootstrap node case).
        apply_one(&mut sm, 1, create(&a)).await.unwrap();
        drain(&rx);
        let cmd = ClusterCommand::SeedFromStandalone {
            streams: vec![a.clone(), b.clone()],
            viewers: vec![default_viewer(&a), default_viewer(&b)],
            delete_tokens: vec![
                ("a".into(), "token-a".into()),
                ("b".into(), "token-b".into()),
            ],
            api_token: Some("seed-token".into()),
            pending_delete_stream_ids: vec!["b".into()],
        };
        assert_eq!(
            apply_one(&mut sm, 2, cmd).await.unwrap(),
            ClusterResponse::Ok
        );
        assert!(matches!(
            sm.db().stream_get("b"),
            crate::db::DbLookup::Ok(_)
        ));
        assert_eq!(sm.db().viewer_list("b").len(), 1);
        assert_eq!(sm.db().stream_pending_delete("b"), Some(true));
        assert!(matches!(
            sm.db().stream_get_with_token("b"),
            crate::db::DbLookup::Ok((_, token)) if token == "token-b"
        ));
        assert_eq!(sm.db().token_get().unwrap().as_deref(), Some("seed-token"));
        let effects = drain(&rx);
        assert!(matches!(
            effects.as_slice(),
            [StateEffect::ApiToken(t), StateEffect::DrainStream(id)]
                if t == "seed-token" && id == "b"
        ));

        // Without a token nothing token-related is emitted.
        let cmd = ClusterCommand::SeedFromStandalone {
            streams: vec![],
            viewers: vec![],
            delete_tokens: vec![],
            api_token: None,
            pending_delete_stream_ids: vec![],
        };
        assert_eq!(
            apply_one(&mut sm, 3, cmd).await.unwrap(),
            ClusterResponse::Ok
        );
        assert!(drain(&rx).is_empty());
    }

    #[tokio::test]
    async fn seed_from_standalone_preserves_delete_tokens_across_replicas() {
        let (mut bootstrap, _rx1) = sm_with_effects();
        let (mut follower, _rx2) = sm_with_effects();
        let seeded = stream("seeded");
        let cmd = ClusterCommand::SeedFromStandalone {
            streams: vec![seeded.clone()],
            viewers: vec![default_viewer(&seeded)],
            delete_tokens: vec![("seeded".into(), "shared-token".into())],
            api_token: None,
            pending_delete_stream_ids: vec![],
        };
        assert_eq!(
            apply_one(&mut bootstrap, 1, cmd.clone()).await.unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(
            apply_one(&mut follower, 1, cmd).await.unwrap(),
            ClusterResponse::Ok
        );

        let bootstrap_token = match bootstrap.db().stream_get_with_token("seeded") {
            crate::db::DbLookup::Ok((_, token)) => token,
            _ => panic!("bootstrap row missing"),
        };
        let follower_token = match follower.db().stream_get_with_token("seeded") {
            crate::db::DbLookup::Ok((_, token)) => token,
            _ => panic!("follower row missing"),
        };
        assert_eq!(bootstrap_token, "shared-token");
        assert_eq!(follower_token, bootstrap_token);

        // A delete fenced by the bootstrap row's identity must apply on the
        // follower too; before the token was replicated this returned Conflict.
        let begin = ClusterCommand::BeginDeleteStream {
            id: "seeded".into(),
            expected_created_at: Some(seeded.created_at),
            expected_delete_token: Some(bootstrap_token),
        };
        assert_eq!(
            apply_one(&mut follower, 2, begin).await.unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(follower.db().stream_pending_delete("seeded"), Some(true));
    }

    #[tokio::test]
    async fn seed_from_standalone_derives_a_deterministic_token_when_missing() {
        let (mut first, _rx1) = sm_with_effects();
        let (mut second, _rx2) = sm_with_effects();
        let seeded = stream("legacy-seed");
        let cmd = ClusterCommand::SeedFromStandalone {
            streams: vec![seeded.clone()],
            viewers: vec![default_viewer(&seeded)],
            delete_tokens: vec![],
            api_token: None,
            pending_delete_stream_ids: vec![],
        };
        assert_eq!(
            apply_one(&mut first, 1, cmd.clone()).await.unwrap(),
            ClusterResponse::Ok
        );
        assert_eq!(
            apply_one(&mut second, 1, cmd).await.unwrap(),
            ClusterResponse::Ok
        );
        let expected = crate::db::legacy_delete_token(&seeded.id, &seeded.publish_key);
        for sm in [&first, &second] {
            assert!(matches!(
                sm.db().stream_get_with_token(&seeded.id),
                crate::db::DbLookup::Ok((_, token)) if token == expected
            ));
        }
    }

    #[tokio::test]
    async fn seed_from_standalone_surfaces_storage_errors() {
        let seed = |streams: Vec<Stream>,
                    viewers: Vec<StreamViewer>,
                    api_token: Option<String>,
                    pending: Vec<String>| ClusterCommand::SeedFromStandalone {
            streams,
            viewers,
            delete_tokens: vec![],
            api_token,
            pending_delete_stream_ids: pending,
        };

        // Stream insert failing for a non-constraint reason.
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "ALTER TABLE streams RENAME TO streams_gone");
        assert!(
            apply_one(&mut sm, 1, seed(vec![stream("x")], vec![], None, vec![]))
                .await
                .is_err()
        );
        assert!(sm.applied_state().await.unwrap().0.is_none());

        // Viewer insert failing.
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "DROP TABLE stream_viewers");
        assert!(
            apply_one(
                &mut sm,
                1,
                seed(vec![], vec![extra_viewer("x", "vx")], None, vec![])
            )
            .await
            .is_err()
        );

        // Token write failing.
        let (mut sm, _rx) = sm_with_effects();
        exec(
            &sm,
            "CREATE TRIGGER no_settings BEFORE INSERT ON settings \
             BEGIN SELECT RAISE(ABORT, 'blocked'); END;",
        );
        assert!(
            apply_one(&mut sm, 1, seed(vec![], vec![], Some("t".into()), vec![]))
                .await
                .is_err()
        );

        // Pending-delete re-mark failing.
        let (mut sm, _rx) = sm_with_effects();
        apply_one(&mut sm, 1, create(&stream("p"))).await.unwrap();
        exec(
            &sm,
            "CREATE TRIGGER no_update BEFORE UPDATE ON streams \
             BEGIN SELECT RAISE(ABORT, 'blocked'); END;",
        );
        assert!(
            apply_one(&mut sm, 2, seed(vec![], vec![], None, vec!["p".into()]))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn command_storage_errors_fail_apply_without_advancing() {
        // CreateStream with a mismatched default viewer is a Db error.
        let (mut sm, _rx) = sm_with_effects();
        let s = stream("e1");
        let mut bad_viewer = default_viewer(&s);
        bad_viewer.stream_id = "other".into();
        assert!(
            apply_one(
                &mut sm,
                1,
                ClusterCommand::CreateStream {
                    stream: s.clone(),
                    default_viewer: bad_viewer,
                    delete_token: String::new(),
                }
            )
            .await
            .is_err()
        );
        assert!(sm.applied_state().await.unwrap().0.is_none());

        apply_one(&mut sm, 1, create(&s)).await.unwrap();
        apply_one(
            &mut sm,
            2,
            ClusterCommand::CreateViewer {
                viewer: extra_viewer("e1", "ev2"),
            },
        )
        .await
        .unwrap();

        // Mark pending first so the finalize DELETE actually matches a row
        // and trips the trigger below.
        exec(
            &sm,
            "UPDATE streams SET pending_delete=1 WHERE id='e1';
             CREATE TRIGGER no_update BEFORE UPDATE ON streams \
             BEGIN SELECT RAISE(ABORT, 'blocked'); END;
             CREATE TRIGGER no_delete BEFORE DELETE ON streams \
             BEGIN SELECT RAISE(ABORT, 'blocked'); END;
             CREATE TRIGGER no_viewer_delete BEFORE DELETE ON stream_viewers \
             BEGIN SELECT RAISE(ABORT, 'blocked'); END;
             CREATE TRIGGER no_settings BEFORE INSERT ON settings \
             BEGIN SELECT RAISE(ABORT, 'blocked'); END;",
        );
        for cmd in [
            ClusterCommand::BeginDeleteStream {
                id: "e1".into(),
                expected_created_at: None,
                expected_delete_token: None,
            },
            ClusterCommand::FinalizeDeleteStream { id: "e1".into() },
            ClusterCommand::SetStreamEnabled {
                id: "e1".into(),
                enabled: false,
                preserve_pending_delete: false,
            },
            ClusterCommand::DeleteViewer {
                stream_id: "e1".into(),
                viewer_id: "ev2".into(),
            },
            ClusterCommand::SetApiToken { token: "t".into() },
            ClusterCommand::SetClusterId { id: "c".into() },
        ] {
            assert!(
                apply_one(&mut sm, 3, cmd.clone()).await.is_err(),
                "{cmd:?} must fail the apply"
            );
        }
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(2)));

        // Make the stream acquirable again, then break the owner/viewer tables.
        exec(
            &sm,
            "DROP TRIGGER no_update;
             UPDATE streams SET pending_delete=0 WHERE id='e1';
             DROP TABLE stream_viewers;
             DROP TABLE stream_owners;",
        );
        for cmd in [
            ClusterCommand::CreateViewer {
                viewer: extra_viewer("e1", "ev3"),
            },
            ClusterCommand::AcquireStreamOwner {
                stream_id: "e1".into(),
                node_id: 1,
                epoch: 1,
                acquired_at: 1,
            },
            ClusterCommand::ReleaseStreamOwner {
                stream_id: "e1".into(),
                epoch: 1,
            },
            ClusterCommand::ReleaseOwnersForNode {
                node_id: 1,
                max_epoch: u64::MAX,
            },
        ] {
            assert!(
                apply_one(&mut sm, 3, cmd.clone()).await.is_err(),
                "{cmd:?} must fail the apply"
            );
        }
    }

    #[tokio::test]
    async fn persist_failure_fails_blank_and_membership_entries() {
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "DROP TABLE raft_meta");
        assert!(
            sm.apply(vec![Entry {
                log_id: log_id(1),
                payload: EntryPayload::Blank,
            }])
            .await
            .is_err()
        );
        assert!(
            sm.apply(vec![Entry {
                log_id: log_id(1),
                payload: EntryPayload::Membership(membership(&[1])),
            }])
            .await
            .is_err()
        );
        assert!(
            apply_one(&mut sm, 1, ClusterCommand::SetClusterId { id: "x".into() })
                .await
                .is_err()
        );
        assert!(sm.applied_state().await.unwrap().0.is_none());
    }

    #[tokio::test]
    async fn snapshot_build_and_reload_from_db() {
        let (mut sm, _rx) = sm_with_effects();

        // Snapshot before anything was applied has an index-less id.
        let mut builder = sm.get_snapshot_builder().await;
        let empty = builder.build_snapshot().await.unwrap();
        assert!(empty.meta.last_log_id.is_none());
        assert!(empty.meta.last_log_id.is_none());

        sm.apply(vec![Entry {
            log_id: log_id(1),
            payload: EntryPayload::Membership(membership(&[1])),
        }])
        .await
        .unwrap();
        let s = stream("snap");
        apply_one(&mut sm, 2, create(&s)).await.unwrap();
        apply_one(
            &mut sm,
            3,
            ClusterCommand::AcquireStreamOwner {
                stream_id: "snap".into(),
                node_id: 1,
                epoch: 0,
                acquired_at: 9,
            },
        )
        .await
        .unwrap();
        apply_one(
            &mut sm,
            4,
            ClusterCommand::SetApiToken { token: "tk".into() },
        )
        .await
        .unwrap();
        apply_one(
            &mut sm,
            5,
            ClusterCommand::SetClusterId { id: "cid".into() },
        )
        .await
        .unwrap();

        let snap = builder.build_snapshot().await.unwrap();
        assert_eq!(snap.meta.last_log_id, Some(log_id(5)));
        let app: AppSnapshot = serde_json::from_slice(snap.snapshot.get_ref()).unwrap();
        assert_eq!(app.streams.len(), 1);
        assert_eq!(app.viewers.len(), 1);
        assert_eq!(app.owners.len(), 1);
        assert_eq!(app.api_token.as_deref(), Some("tk"));
        assert_eq!(app.cluster_id.as_deref(), Some("cid"));
        assert_eq!(app.last_applied_index, Some(5));

        // Cached copy.
        let cur = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(cur.meta, snap.meta);

        // A new instance (after restart) loads the persisted blob from SQLite.
        let mut reopened = SqliteStateMachine::new(Arc::clone(sm.db())).unwrap();
        let loaded = reopened.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(loaded.meta, snap.meta);
        assert_eq!(loaded.snapshot.get_ref(), snap.snapshot.get_ref());
        // Second call is served from the cache populated by the first.
        assert!(reopened.get_current_snapshot().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn snapshot_build_completes_during_continuous_apply() {
        use std::sync::atomic::AtomicBool;

        let (mut sm, _rx) = sm_with_effects();
        // Make encoding nontrivial while an independent writer keeps advancing
        // the applied index. Completion must not require a quiet write window.
        for index in 1..=128_u64 {
            apply_one(&mut sm, index, create(&stream(&format!("stress-{index}"))))
                .await
                .unwrap();
        }

        let writing = Arc::new(AtomicBool::new(true));
        let stop_writer = Arc::clone(&writing);
        let mut writer_sm = sm.clone();
        let writer = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let mut index = 129_u64;
                while stop_writer.load(Ordering::Relaxed) {
                    writer_sm
                        .apply(vec![Entry {
                            log_id: log_id(index),
                            payload: EntryPayload::Blank,
                        }])
                        .await
                        .unwrap();
                    index += 1;
                }
            });
        });

        let mut builder = sm.get_snapshot_builder().await;
        let build = tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(builder.build_snapshot())
        });
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), build).await;
        writing.store(false, Ordering::Relaxed);
        writer.join().unwrap();

        let snapshot = result
            .expect("snapshot must finish despite concurrent apply")
            .unwrap()
            .unwrap();
        let data: AppSnapshot = serde_json::from_slice(snapshot.snapshot.get_ref()).unwrap();
        assert_eq!(data.streams.len(), 128);
        assert_eq!(
            data.last_applied_index,
            snapshot.meta.last_log_id.map(|id| id.index)
        );
    }

    // Holding `apply_lock` across the await is the point: the install must
    // block on it.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn install_snapshot_serializes_with_apply_lock() {
        let (sm, _rx) = sm_with_effects();
        let snap = sm
            .clone()
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let meta = snap.meta.clone();
        let data = snap.snapshot.get_ref().clone();

        let guard = sm.apply_lock.lock();
        let mut installer = sm.clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = rt.block_on(installer.install_snapshot(&meta, SnapshotBuf::new(data)));
            tx.blocking_send(result.is_ok()).unwrap();
        });

        // While the lock is held by another writer, install must not complete.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(150), rx.recv())
                .await
                .is_err(),
            "install_snapshot must wait for apply_lock"
        );
        drop(guard);
        let completed = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
            .await
            .expect("install_snapshot must complete once apply_lock is released");
        assert!(completed.unwrap());
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn snapshot_storage_failures_are_reported() {
        // Unreadable persisted meta.
        let (sm, _rx) = sm_with_effects();
        exec(
            &sm,
            "INSERT INTO raft_snapshots(id, meta_json, data) VALUES(1, 'garbage', x'00')",
        );
        let mut fresh = SqliteStateMachine::new(Arc::clone(sm.db())).unwrap();
        assert!(fresh.get_current_snapshot().await.is_err());

        // Snapshot table gone: both load and persist fail.
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "DROP TABLE raft_snapshots");
        assert!(sm.get_current_snapshot().await.is_err());
        let mut builder = sm.get_snapshot_builder().await;
        assert!(builder.build_snapshot().await.is_err());

        // Replicated tables unreadable.
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "DROP TABLE stream_owners");
        let mut builder = sm.get_snapshot_builder().await;
        assert!(builder.build_snapshot().await.is_err());
    }

    fn publisher(id: &str, stream_id: &str) -> Publisher {
        Publisher {
            id: id.into(),
            stream_id: stream_id.into(),
            app: "live".into(),
            stream_name: stream_id.into(),
            video_codec: "avc1".into(),
            bytes_in: 100,
            active: true,
            ..Default::default()
        }
    }

    fn player(id: &str, stream_id: &str, viewer_id: &str) -> Player {
        Player {
            id: id.into(),
            stream_id: stream_id.into(),
            viewer_id: viewer_id.into(),
            app: "live".into(),
            stream_name: stream_id.into(),
            bytes_out: 50,
            active: true,
            ..Default::default()
        }
    }

    fn stat(stream_id: &str) -> StatSample {
        StatSample {
            stream_id: stream_id.into(),
            bitrate_in_kbps: 1.0,
            ts: 1,
            ..Default::default()
        }
    }

    fn snap_meta(last: Option<LogId>, mem: Membership<u64, BasicNode>) -> SnapshotMeta {
        SnapshotMeta {
            last_log_id: last,
            last_membership: StoredMembership::new(last, mem),
        }
    }

    #[tokio::test]
    async fn install_snapshot_preserves_surviving_sessions_and_kicks_others() {
        let (mut sm, rx) = sm_with_effects();
        let keep = stream("keep");
        let gone = stream("gone");
        apply_one(&mut sm, 1, create(&keep)).await.unwrap();
        apply_one(&mut sm, 2, create(&gone)).await.unwrap();
        let revoked = extra_viewer("keep", "revoked");
        apply_one(&mut sm, 3, ClusterCommand::CreateViewer { viewer: revoked })
            .await
            .unwrap();
        drain(&rx);

        let db = Arc::clone(sm.db());
        let keep_viewer = default_viewer(&keep);
        let gone_viewer = default_viewer(&gone);
        assert!(db.publisher_try_acquire(&publisher("pub-keep", "keep")));
        assert!(db.publisher_try_acquire(&publisher("pub-gone", "gone")));
        assert!(db.player_try_acquire(&player("pl-keep", "keep", &keep_viewer.id)));
        assert!(db.player_try_acquire(&player("pl-revoked", "keep", "revoked")));
        assert!(db.player_try_acquire(&player("pl-gone", "gone", &gone_viewer.id)));
        assert!(db.stat_add(&stat("keep")));
        assert!(db.stat_add(&stat("gone")));

        // Leader-side snapshot: `gone` fully deleted, `revoked` viewer removed,
        // `pend` mid-delete, plus owners, token and cluster id.
        let pend = stream("pend");
        let snap = AppSnapshot {
            streams: vec![keep.clone(), pend.clone()],
            viewers: vec![keep_viewer.clone(), default_viewer(&pend)],
            owners: vec![crate::db::StreamOwner {
                stream_id: "keep".into(),
                owner_node_id: 2,
                epoch: 11,
                acquired_at: 3,
            }],
            api_token: Some("snap-token".into()),
            cluster_id: Some("snap-cluster".into()),
            last_applied_index: Some(20),
            pending_delete_stream_ids: vec!["pend".into()],
            delete_tokens: vec![
                ("keep".into(), "keep-token".into()),
                ("pend".into(), "pend-token".into()),
            ],
        };
        let meta = snap_meta(Some(log_id(20)), membership(&[1, 2]));
        let data = serde_json::to_vec(&snap).unwrap();
        sm.install_snapshot(&meta, SnapshotBuf::new(data.clone()))
            .await
            .unwrap();

        // Durable state replaced.
        let ids: Vec<String> = db.stream_list().into_iter().map(|s| s.id).collect();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&"keep".to_string()) && ids.contains(&"pend".to_string()));
        assert_eq!(db.stream_pending_delete("pend"), Some(true));
        // Delete identities survive the snapshot, so a later begin-delete
        // carrying the leader's token is accepted on the restored node.
        assert!(matches!(
            db.stream_get_with_token("keep"),
            crate::db::DbLookup::Ok((_, token)) if token == "keep-token"
        ));
        assert_eq!(db.stream_owner_get("keep").map(|o| o.epoch), Some(11));
        assert_eq!(db.token_get().unwrap().as_deref(), Some("snap-token"));
        assert_eq!(
            db.setting_get("cluster_id").as_deref(),
            Some("snap-cluster")
        );

        // Local sessions: only rows whose parents survived were kept.
        let pubs: Vec<String> = db.publisher_list_all().into_iter().map(|p| p.id).collect();
        assert_eq!(pubs, vec!["pub-keep".to_string()]);
        let players: Vec<String> = db.player_list_all().into_iter().map(|p| p.id).collect();
        assert_eq!(players, vec!["pl-keep".to_string()]);
        assert_eq!(db.stat_recent("keep", 10).len(), 1);
        assert!(db.stat_recent("gone", 10).is_empty());
        assert_eq!(db.player_active_count_for_viewer("revoked"), 0);
        assert_eq!(db.player_active_count_for_viewer(&gone_viewer.id), 0);

        // Effects: drains for pend + gone (publisher, player), revoke, token.
        let effects = drain(&rx);
        let drains: Vec<&str> = effects
            .iter()
            .filter_map(|e| match e {
                StateEffect::DrainStream(id) => Some(id.as_str()),
                _ => None,
            })
            .collect();
        assert!(drains.contains(&"pend") && drains.contains(&"gone"));
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, StateEffect::RevokeViewer(v) if v == "revoked"))
        );
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, StateEffect::ApiToken(t) if t == "snap-token"))
        );
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, StateEffect::OwnershipChanged)),
            "snapshot owners must emit OwnershipChanged so fencing refreshes immediately"
        );

        // Raft bookkeeping updated and snapshot persisted.
        let (applied, mem) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(20)));
        assert_eq!(mem, meta.last_membership);
        let cur = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(cur.meta, meta);
        let mut reopened = SqliteStateMachine::new(Arc::clone(&db)).unwrap();
        assert_eq!(reopened.applied_state().await.unwrap().0, Some(log_id(20)));
        let persisted = reopened.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(persisted.snapshot.get_ref(), &data);
    }

    #[tokio::test]
    async fn install_snapshot_without_log_id_and_failure_paths() {
        let (mut sm, rx) = sm_with_effects();
        let empty = serde_json::to_vec(&AppSnapshot::default()).unwrap();
        let meta = snap_meta(None, Membership::default());
        sm.install_snapshot(&meta, SnapshotBuf::new(empty.clone()))
            .await
            .unwrap();
        assert!(sm.applied_state().await.unwrap().0.is_none());
        let effects = drain(&rx);
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, StateEffect::OwnershipChanged)),
            "empty snapshot owners must still emit OwnershipChanged to clear stale fencing"
        );
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, StateEffect::ApiToken(t) if t.is_empty())),
            "empty snapshot must clear in-memory api_token (None → empty)"
        );
        assert!(
            effects
                .iter()
                .all(|e| matches!(e, StateEffect::OwnershipChanged | StateEffect::ApiToken(_))),
            "empty snapshot with default payload should only emit OwnershipChanged + ApiToken clear"
        );

        // Legacy / omitted cluster_id (None) must not wipe a persisted identity.
        // A snapshot that omits `cluster_id` (legacy payload) must not wipe a
        // persisted identity, while an omitted `api_token` does clear.
        let (mut sm_cid, _rx_cid) = sm_with_effects();
        assert!(sm_cid.db().setting_set("cluster_id", "keep-cid").is_ok());
        assert!(sm_cid.db().token_replace("stale-token").is_ok());
        let empty_legacy = serde_json::to_vec(&AppSnapshot::default()).unwrap();
        sm_cid
            .install_snapshot(&meta, SnapshotBuf::new(empty_legacy))
            .await
            .unwrap();
        assert_eq!(
            sm_cid.db().setting_get("cluster_id").as_deref(),
            Some("keep-cid"),
            "omitted snapshot cluster_id must preserve the existing settings row"
        );
        assert_eq!(
            sm_cid.db().token_get().unwrap(),
            None,
            "omitted snapshot api_token must clear the persisted bearer"
        );

        // Undecodable payload.
        assert!(
            sm.install_snapshot(&meta, SnapshotBuf::new(b"not json".to_vec()))
                .await
                .is_err()
        );

        // Snapshot with conflicting rows fails inside the install transaction
        // and leaves the previous state untouched.
        let (mut sm, _rx) = sm_with_effects();
        apply_one(&mut sm, 1, create(&stream("orig")))
            .await
            .unwrap();
        let dup = AppSnapshot {
            streams: vec![stream("d"), stream("d")],
            ..Default::default()
        };
        let meta = snap_meta(Some(log_id(9)), membership(&[1]));
        assert!(
            sm.install_snapshot(&meta, SnapshotBuf::new(serde_json::to_vec(&dup).unwrap()))
                .await
                .is_err()
        );
        assert!(matches!(
            sm.db().stream_get("orig"),
            crate::db::DbLookup::Ok(_)
        ));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(1)));

        // Snapshot blob persistence failing after install.
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "DROP TABLE raft_snapshots");
        assert!(
            sm.install_snapshot(&meta, SnapshotBuf::new(empty.clone()))
                .await
                .is_err()
        );

        // last_applied persistence failing after install.
        let (mut sm, _rx) = sm_with_effects();
        exec(&sm, "DROP TABLE raft_meta");
        assert!(
            sm.install_snapshot(&meta, SnapshotBuf::new(empty))
                .await
                .is_err()
        );
    }

    #[test]
    fn effects_without_channel_are_dropped() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let sm = SqliteStateMachine::new(db).unwrap();
        // No channel registered: emitting must be a silent no-op.
        sm.emit_effect(StateEffect::OwnershipChanged);
        assert_eq!(
            sm.apply_command(&ClusterCommand::SetApiToken { token: "x".into() }),
            ClusterResponse::Ok
        );
    }
}
