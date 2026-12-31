//! ClusterManager: Raft lifecycle, durable mutations, media hub.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use openraft::BasicNode;
use openraft::ChangeMembers;
use openraft::Config as RaftConfig;
use openraft::RaftMetrics;
use openraft::async_runtime::WatchReceiver;
use parking_lot::Mutex;
use tokio::net::TcpListener;

use crate::cluster::NodeId;
use crate::cluster::admission::{
    AdmissionController, IngressEligibility, measure_interface_utilization,
};
use crate::cluster::command::{ClusterCommand, ClusterResponse};
use crate::cluster::config::ClusterConfig;
use crate::cluster::health::{HealthTracker, NodeHealthState};
use crate::cluster::media::InboundSubscribeVerdict;
use crate::cluster::media::hub::{
    ExportQueue, ExportedFrame, InjectQueue, InjectedFrame, MediaHub, STANDBY_SUB_OWNER,
};
use crate::cluster::media::ownership::OwnershipTracker;
use crate::cluster::membership::{
    JoinReseedAction, bootstrap_single_node, check_join_reseed, seed_from_local_db,
    verify_cluster_identity,
};
use crate::cluster::metrics::{ClusterMetrics, ClusterStreamInfo, NodeInfo};
use crate::cluster::network::{self, JoinPeerInfo, NetworkFactory};
use crate::cluster::raft::Raft;
use crate::cluster::raft::log_store::SqliteLogStore;
use crate::cluster::raft::state_machine::SqliteStateMachine;
use crate::cluster::security::{build_client_tls, build_server_tls};
use crate::cluster::state::ClusterMeta;
use crate::db::{Db, Stream, StreamViewer};
use crate::state::CoordError;

use rustls::ClientConfig;

const CLUSTER_ID_SETTING: &str = "cluster_id";
/// Written only after a bootstrap node's cluster-ID init and standalone-data
/// seed both complete. Lets a restart tell a genuinely-already-seeded node
/// apart from one that crashed between `raft.initialize()` (which already
/// left durable Raft state, so `raft_has_state()` alone can't tell) and the
/// seed actually landing.
const BOOTSTRAP_SEEDED_SETTING: &str = "bootstrap_seeded";
pub(crate) const RAFT_WRITE_TIMEOUT_MSG: &str = "raft write timed out";
/// Upper bound for a Raft write issued on behalf of a client (local or
/// forwarded). Without it, a quorum-less leader parks the caller forever.
pub(crate) const RAFT_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
/// Stale ownership rows are released with one epoch-fenced Raft write each;
/// cap how many a single drain attempt submits so a slow leader or quorum
/// cannot block startup or a health tick for `count * 2s`.
const PENDING_STREAM_CLEANUP_BATCH: usize = 4;
/// Reject re-sent `admin_proof` values captured from the control plane.
const ADMIN_PROOF_REPLAY_TTL: Duration = Duration::from_secs(600);
/// Bounded retry budget for re-learning peer media addresses after a restart.
const TOPOLOGY_RECOVERY_TIMEOUT_SECS: u64 = 10;
const TOPOLOGY_RECOVERY_RETRY_MS: u64 = 500;
/// Warning threshold for the pending ambiguous-acquire list. The list holds
/// the writes whose outcome is still unknown, so it is not capped by count:
/// a record whose write is still open must not be dropped, or the write could
/// land later without ever being reconciled. It is bounded by age instead —
/// see `AMBIGUOUS_ACQUIRE_MAX_AGE`.
const MAX_PENDING_AMBIGUOUS_ACQUIRES: usize = 1024;
/// Maximum age of an ambiguous-acquire record whose outcome is still unknown.
/// A write that is still open after this long does not land any more, so the
/// record is dropped with a warning instead of being retried for the lifetime
/// of the process.
const AMBIGUOUS_ACQUIRE_MAX_AGE: Duration = Duration::from_secs(600);
/// Bound on the wait for a freshly added learner to reach line-rate. Kept
/// under `network`'s 8s control round trip so a slow catch-up surfaces as
/// this error on the joiner instead of a client-side round-trip timeout.
const JOIN_CATCHUP_TIMEOUT: Duration = Duration::from_secs(6);
/// How long a forwarded join stays out of prune before a membership snapshot
/// lists that peer. Three catch-up intervals: long enough that a stale
/// metrics notification cannot drop the peer, short enough that a reverted
/// join is pruned.
const JOIN_MEMBERSHIP_HOLD: Duration = Duration::from_secs(JOIN_CATCHUP_TIMEOUT.as_secs() * 3);

/// How a cluster write failed. A write that never reached the cluster cannot
/// commit, while a dispatched write may still commit after the caller gave
/// up — only the latter has to be reconciled.
enum WriteFailure {
    /// The write never reached the cluster, so it can never commit.
    Undispatched(CoordError),
    /// The write was dispatched; it may still commit.
    Dispatched(CoordError),
}

impl WriteFailure {
    /// The error the caller sees.
    fn into_coord_error(self) -> CoordError {
        match self {
            WriteFailure::Undispatched(e) | WriteFailure::Dispatched(e) => e,
        }
    }

    /// The error the caller sees, with dispatched writes marked as ambiguous.
    /// Used by state transitions where a 500 response and a possibly committed
    /// write would disagree (see `begin_delete_stream_expecting`).
    fn into_ambiguous_coord_error(self) -> CoordError {
        match self {
            WriteFailure::Undispatched(e) => e,
            WriteFailure::Dispatched(CoordError::Cluster(msg)) => CoordError::Cluster(format!(
                "{}{msg}",
                crate::state::AMBIGUOUS_CLUSTER_WRITE_PREFIX
            )),
            WriteFailure::Dispatched(e) => e,
        }
    }
}

/// Failure of a node-wide ownership release.
///
/// Carries the epoch fence that was used, so the caller can queue a retry that
/// only deletes rows captured before the failure.
#[derive(Debug)]
pub struct NodeReleaseError {
    pub fence: u64,
    pub error: CoordError,
}

/// Name of a node in the API: its configured name, or `node-<id>`.
fn display_name(id: NodeId, name: Option<&str>) -> String {
    name.map_or_else(|| format!("node-{id}"), str::to_owned)
}

/// Resolve control/media addresses from a heartbeat payload.
///
/// With mTLS, the authenticated peer is bound to its certificate identity, so
/// reported addresses may update routing. On plaintext clusters the shared
/// `CLUSTER_SECRET` lets any holder authenticate as any `node_id`, so only
/// previously registered addresses (join / topology refresh) are trusted.
fn heartbeat_routing_addrs(
    tls_enabled: bool,
    reported_control: &str,
    reported_media: &str,
    known: Option<(&str, &str)>,
) -> (Option<String>, Option<String>) {
    if tls_enabled {
        let ctrl = (!reported_control.is_empty()).then(|| reported_control.to_string());
        let media = (!reported_media.is_empty()).then(|| reported_media.to_string());
        return (ctrl, media);
    }
    known
        .map(|(c, m)| {
            (
                (!c.is_empty()).then(|| c.to_string()),
                (!m.is_empty()).then(|| m.to_string()),
            )
        })
        .unwrap_or((None, None))
}

/// Record a rejected peer-address value and report whether it is newly seen.
/// A peer that keeps advertising the same invalid address only warns once
/// instead of on every heartbeat.
fn note_rejected_peer_addr(
    seen: &Mutex<std::collections::HashMap<(NodeId, u8), String>>,
    node_id: NodeId,
    kind: u8,
    value: &str,
) -> bool {
    let mut seen = seen.lock();
    if seen.get(&(node_id, kind)).map(String::as_str) == Some(value) {
        return false;
    }
    seen.insert((node_id, kind), value.to_string());
    true
}

pub struct ClusterManager {
    pub config: ClusterConfig,
    db: Arc<Db>,
    raft: Raft,
    network: Arc<NetworkFactory>,
    health: Arc<HealthTracker>,
    admission: Arc<AdmissionController>,
    /// True while a bandwidth probe task is running; the health loop never
    /// awaits the probe, so a stalled subprocess cannot delay heartbeats.
    bandwidth_probe_inflight: Arc<std::sync::atomic::AtomicBool>,
    /// Set while [`Self::learn_missing_members`] asks the known peers.
    member_lookup_inflight: std::sync::atomic::AtomicBool,
    media: Arc<MediaHub>,
    meta: Arc<ClusterMeta>,
    ownership: Arc<OwnershipTracker>,
    inject: Arc<InjectQueue>,
    /// Ordered export path — one worker preserves RTMP frame order.
    /// Byte-bounded (drop-oldest) so librtmp2 drain cannot grow unbounded.
    export_q: Arc<ExportQueue>,
    rt_handle: tokio::runtime::Handle,
    last_metrics: Mutex<Option<RaftMetrics<crate::cluster::raft::TypeConfig>>>,
    /// Joins this node already accepted whose peer is not in the membership
    /// snapshot yet. Pruning keeps them until a snapshot lists them or
    /// [`JOIN_MEMBERSHIP_HOLD`] elapses. Ordering the two events by wall
    /// clock alone is not enough, because a stale metrics notification can
    /// be observed after the join was recorded.
    joins_awaiting_membership: Mutex<HashMap<NodeId, Instant>>,
    /// Latest API token from a snapshot/command that arrived before session
    /// hooks existed. Applied when the hooks are registered, so a clear is not
    /// dropped by the health loop in that window.
    pending_api_token: Mutex<Option<String>>,
    tls_client: Option<Arc<ClientConfig>>,
    /// Optional hooks into HTTP/RTMP markers + live API bearer.
    session_hooks: Mutex<Option<SessionHooks>>,
    /// Per-peer publisher/player counts from heartbeats.
    peer_session_counts: Mutex<std::collections::HashMap<NodeId, (u64, u64)>>,
    /// Per-peer per-stream player counts from heartbeats.
    peer_stream_players:
        Mutex<std::collections::HashMap<NodeId, std::collections::HashMap<String, u64>>>,
    /// Per-peer per-viewer (play-key) player counts from heartbeats.
    peer_viewer_players:
        Mutex<std::collections::HashMap<NodeId, std::collections::HashMap<String, u64>>>,
    /// Peers whose last heartbeat attempt failed. The first failure of a peer
    /// warns, repeated failures only debug-log, and a successful heartbeat
    /// clears the entry — an unreachable peer must not log once per
    /// heartbeat interval.
    heartbeat_failures: Mutex<std::collections::HashSet<NodeId>>,
    /// Raft state-machine side-effect channel (drain/revoke/token).
    effects_rx:
        Mutex<Option<std::sync::mpsc::Receiver<crate::cluster::raft::state_machine::StateEffect>>>,
    /// Streams whose `ClearDrainStream` effect arrived while this node still
    /// had live local RTMP sessions on them (e.g. mid catch-up, having
    /// applied `DrainStream` and `ClearDrainStream` back to back before the
    /// RTMP poll loop reacted to the marker). Retried until local sessions
    /// actually drain — see `retry_pending_drain_clears`.
    pending_drain_clears: Mutex<std::collections::HashSet<String>>,
    /// (stream_id, node_id, acquired_at, queued_at) for `AcquireStreamOwner`
    /// writes that failed before Raft answered (the local 2s deadline
    /// elapsed, or a forwarded write failed with a transport error).
    /// Dropping that future does not cancel an in-flight write, so it can
    /// still commit afterward; reconciled on the next health tick — see
    /// `reconcile_ambiguous_acquires`. A record whose write is still open
    /// after `AMBIGUOUS_ACQUIRE_MAX_AGE` is dropped with a warning instead
    /// of being retried forever.
    pending_ambiguous_acquires: Mutex<Vec<(String, u64, i64, Instant)>>,
    /// Nodes whose membership removal committed but
    /// [`Self::release_owners_for_node`] has not yet succeeded. Retried on
    /// the leader health tick — a removed node has no `down_since`, so the
    /// normal DOWN sweep will not pick this up.
    pending_node_cleanups: Mutex<std::collections::HashSet<(NodeId, u64)>>,
    /// Streams whose local-publisher check failed while ownership moved away;
    /// retried on later sync ticks so a transient read error cannot leave a
    /// stale publisher exporting under the old epoch.
    pending_publisher_checks: Mutex<std::collections::HashSet<String>>,
    /// `(stream_id, epoch)` ownership rows left by a previous run of this
    /// node whose startup release could not be forwarded yet (a follower
    /// without the admin proof token). Retried with epoch fencing, so a
    /// stream this node re-acquired after restart (new epoch) is never
    /// deleted by the deferred cleanup.
    pending_stream_cleanups: Mutex<std::collections::HashSet<(String, u64)>>,
    /// Guards against stacking drain tasks: the health loop spawns at most one
    /// bounded [`Self::retry_pending_stream_cleanups`] run at a time.
    pending_cleanup_drain_running: AtomicBool,
    /// A publisher ownership reacquire after isolation failed transiently;
    /// retry it on subsequent healthy ticks instead of waiting for another
    /// isolation transition that may never come.
    recovery_retry_pending: AtomicBool,
    /// (app, stream_id) -> owner node this node currently holds a
    /// standby-replica media subscription against. Reconciled every health
    /// tick against the deterministic replica placement so CLUSTER_MEDIA_REPLICAS
    /// actually causes standby nodes to receive continuous media, not just be
    /// reported as replicas with no data behind them.
    standby_subs: Arc<Mutex<std::collections::HashMap<(String, String), NodeId>>>,
    state_machine: SqliteStateMachine,
    /// Recently accepted `admin_proof` values — blocks captured ClientWrite /
    /// membership proofs from being replayed while the API token is unchanged.
    used_admin_proofs: Mutex<HashMap<String, Instant>>,
    /// Join proofs this node accepted whose outcome the joiner may not have
    /// learned yet: the `JoinResponse` can be lost after the membership
    /// change already committed. The joiner's proof is a static
    /// `CLUSTER_JOIN_PROOF` configuration value, so spending it before the
    /// joiner knows the outcome leaves it unable to retry its join at all.
    /// The proof is spent only once the new member is observed alive — its
    /// first heartbeat proves the joiner learned the outcome — see
    /// `defer_join_proof_burn`.
    pending_join_proofs: Mutex<HashMap<NodeId, (String, Instant)>>,
    /// Last peer-address value rejected per `(node, kind)`, so a peer that
    /// keeps advertising an invalid address (mTLS heartbeat) only warns when the
    /// rejected value changes instead of on every heartbeat.
    rejected_peer_addrs: Mutex<std::collections::HashMap<(NodeId, u8), String>>,
}

/// Shared with AppState so Raft applies can mark deleted streams / revoked viewers
/// and refresh the in-memory bearer token on every node.
#[derive(Clone)]
pub struct SessionHooks {
    pub deleted_streams: Arc<parking_lot::Mutex<std::collections::HashSet<String>>>,
    pub revoked_viewers:
        Arc<parking_lot::Mutex<std::collections::HashMap<String, std::time::Instant>>>,
    pub api_token: Arc<parking_lot::RwLock<String>>,
    /// Force local RTMP publishers off a stream (stale epoch after partition).
    pub force_unpublish_stream: Arc<dyn Fn(&str) + Send + Sync>,
    /// Re-stamp local publisher sessions for a stream after ownership was
    /// reacquired at a fresh epoch, so exported frames carry the epoch the
    /// cluster now stores instead of the pre-partition one. Returns whether
    /// a live publisher connection was re-stamped.
    pub retag_stream_epoch: Arc<dyn Fn(&str, u64) -> bool + Send + Sync>,
    /// Optional local live-session counter for drain wait aggregation.
    pub local_stream_sessions: Arc<dyn Fn(&str) -> u64 + Send + Sync>,
}

impl ClusterManager {
    pub async fn start(
        config: ClusterConfig,
        db: Arc<Db>,
        rt_handle: tokio::runtime::Handle,
    ) -> Result<Arc<Self>, String> {
        if !config.enabled {
            return Err("ClusterManager::start called with CLUSTER_ENABLED=false".into());
        }
        config.validate()?;
        // Raft's storage contract requires votes and appended entries to be
        // durable before they are acknowledged; WAL+NORMAL is only process-crash
        // safe. Do this before any Raft state is read or written.
        db.require_durable_commits()
            .map_err(|e| format!("failed to enable durable Raft commits: {e}"))?;

        let joining = config.join.is_some();
        let join_action = check_join_reseed(&db, joining)?;
        // Refuse resume-without-identity before binding control/media listeners
        // or starting Raft-facing tasks (otherwise Err would leave them live).
        if !config.bootstrap
            && config.join.is_some()
            && matches!(join_action, JoinReseedAction::ResumeExisting)
            && db.setting_get(CLUSTER_ID_SETTING).is_none()
        {
            return Err("local Raft state exists but cluster_id is missing; \
                 finish bootstrap with CLUSTER_BOOTSTRAP or reseed \
                 with an empty DB (see docs/clustering.md#reseed)"
                .into());
        }

        let (tls_server, tls_client) = if config.tls_enabled {
            let server = build_server_tls(
                &config.tls_cert_file,
                &config.tls_key_file,
                &config.tls_ca_file,
            )?;
            let client = build_client_tls(
                &config.tls_cert_file,
                &config.tls_key_file,
                &config.tls_ca_file,
            )?;
            (Some(server), Some(client))
        } else {
            (None, None)
        };

        let raft_cfg = RaftConfig {
            heartbeat_interval: config.heartbeat.as_millis() as u64,
            election_timeout_min: (config.heartbeat.as_millis() as u64)
                .saturating_mul(3)
                .max(1000),
            election_timeout_max: (config.heartbeat.as_millis() as u64)
                .saturating_mul(6)
                .max(2000),
            // The openraft default (200 ms) is below the cost of connect +
            // auth + a snapshot chunk, so installs never complete; align with
            // the transport bound. Chunks are 1 MiB to keep each round trip
            // (and its serde_json array-of-bytes expansion) within that bound.
            install_snapshot_timeout: network::SNAPSHOT_ROUNDTRIP_TIMEOUT.as_millis() as u64,
            snapshot_max_chunk_size: 1024 * 1024,
            ..Default::default()
        };
        let raft_cfg = Arc::new(
            raft_cfg
                .validate()
                .map_err(|e| format!("raft config: {e}"))?,
        );

        let log_store = SqliteLogStore::new(Arc::clone(&db));
        let state_machine = SqliteStateMachine::new(Arc::clone(&db))
            .map_err(|e| format!("state machine init: {e}"))?;
        let sm_handle = state_machine.clone();
        let (effects_tx, effects_rx) = std::sync::mpsc::channel();
        sm_handle.set_effects_tx(effects_tx);
        let network = Arc::new(NetworkFactory::new(
            config.node_id,
            config.secret.clone(),
            tls_client.clone(),
        ));
        let mut net_factory =
            NetworkFactory::new(config.node_id, config.secret.clone(), tls_client.clone());
        net_factory.nodes = Arc::clone(&network.nodes);

        let raft = openraft::Raft::new(
            config.node_id,
            raft_cfg,
            net_factory,
            log_store,
            state_machine,
        )
        .await
        .map_err(|e| format!("raft new: {e}"))?;

        let health = HealthTracker::new(config.peer_timeout());
        let admission = AdmissionController::new(config.clone(), Arc::clone(&health));
        let ownership = Arc::new(OwnershipTracker::new());
        ownership.hydrate_from(&db.stream_owner_list());
        let inject = InjectQueue::new(config.media_queue_mb);
        let meta = Arc::new(ClusterMeta::new());
        let sm_for_media = sm_handle.clone();
        let local_node = config.node_id;
        let meta_for_media = Arc::clone(&meta);
        let is_peer_allowed: crate::cluster::media::MediaMembershipFn = Arc::new(move |id| {
            if id == local_node {
                return true;
            }
            // Control-plane join records addresses before Raft membership is visible.
            if meta_for_media.get(id).is_some() {
                return true;
            }
            sm_for_media
                .last_membership()
                .membership()
                .nodes()
                .any(|(nid, _)| *nid == id)
        });
        let media = MediaHub::new(
            config.node_id,
            config.secret.clone(),
            config.media_queue_mb,
            config.media_replicas,
            Arc::clone(&ownership),
            Arc::clone(&inject),
            tls_server.clone(),
            tls_client.clone(),
            is_peer_allowed,
        );
        media.set_media_max_age_ms(config.media_max_age_ms);
        // Byte-bounded ordered export (class-aware eviction on overload) — see ExportQueue.
        let export_q = ExportQueue::new(config.media_queue_mb);
        {
            let media_export = Arc::clone(&media);
            let export_q = Arc::clone(&export_q);
            tokio::spawn(async move {
                loop {
                    let frames = export_q.wait_and_drain().await;
                    for frame in frames {
                        media_export.fanout_local_frame(frame).await;
                    }
                }
            });
        }
        let advertise = config.advertise_control();
        let media_advertise = config.advertise_media();
        meta.set_addrs(config.node_id, advertise.clone(), media_advertise.clone());
        network.upsert_node(config.node_id, advertise.clone());

        let mgr = Arc::new(Self {
            config: config.clone(),
            db: Arc::clone(&db),
            raft: raft.clone(),
            network: Arc::clone(&network),
            health: Arc::clone(&health),
            admission: Arc::clone(&admission),
            bandwidth_probe_inflight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            member_lookup_inflight: std::sync::atomic::AtomicBool::new(false),
            media: Arc::clone(&media),
            meta: Arc::clone(&meta),
            ownership,
            inject,
            export_q,
            rt_handle,
            last_metrics: Mutex::new(None),
            joins_awaiting_membership: Mutex::new(HashMap::new()),
            pending_api_token: Mutex::new(None),
            tls_client: tls_client.clone(),
            session_hooks: Mutex::new(None),
            peer_session_counts: Mutex::new(std::collections::HashMap::new()),
            peer_stream_players: Mutex::new(std::collections::HashMap::new()),
            peer_viewer_players: Mutex::new(std::collections::HashMap::new()),
            heartbeat_failures: Mutex::new(std::collections::HashSet::new()),
            effects_rx: Mutex::new(Some(effects_rx)),
            pending_drain_clears: Mutex::new(std::collections::HashSet::new()),
            pending_ambiguous_acquires: Mutex::new(Vec::new()),
            pending_node_cleanups: Mutex::new(std::collections::HashSet::new()),
            pending_publisher_checks: Mutex::new(std::collections::HashSet::new()),
            pending_stream_cleanups: Mutex::new(std::collections::HashSet::new()),
            pending_cleanup_drain_running: AtomicBool::new(false),
            recovery_retry_pending: AtomicBool::new(false),
            standby_subs: Arc::new(Mutex::new(std::collections::HashMap::new())),
            state_machine: sm_handle.clone(),
            used_admin_proofs: Mutex::new(HashMap::new()),
            pending_join_proofs: Mutex::new(HashMap::new()),
            rejected_peer_addrs: Mutex::new(std::collections::HashMap::new()),
        });

        let mgr_gate = Arc::clone(&mgr);
        mgr.media
            .set_inbound_subscribe_verdict_gate(Arc::new(move |peer_id, app, stream| {
                let mgr = Arc::clone(&mgr_gate);
                Box::pin(async move {
                    mgr.inbound_media_subscribe_verdict(peer_id, &app, &stream)
                        .await
                })
            }));

        // Control + media listeners
        {
            let mgr_join = Arc::clone(&mgr);
            let on_join: network::JoinAcceptFn = Arc::new(move |nid, ctrl, media_addr, proof| {
                let mgr = Arc::clone(&mgr_join);
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async move {
                        mgr.accept_join(nid, ctrl, media_addr, proof).await
                    })
                })
            });
            let counts_hb = Arc::clone(&mgr);
            let on_heartbeat: Arc<dyn Fn(network::HeartbeatInfo) + Send + Sync> =
                Arc::new(move |info: network::HeartbeatInfo| counts_hb.note_peer_heartbeat(info));
            let mgr_admin = Arc::clone(&mgr);
            let on_admin: Arc<
                dyn Fn(network::ControlMessage) -> network::ControlMessage + Send + Sync,
            > = Arc::new(move |msg| mgr_admin.handle_admin_control(msg));
            let mgr_stats = Arc::clone(&mgr);
            let on_stats: Arc<dyn Fn(String) -> serde_json::Value + Send + Sync> =
                Arc::new(move |stream_id| mgr_stats.local_stream_stats_json(&stream_id));

            let bind = config
                .control_socket_addr()
                .map_err(|e| format!("CLUSTER_BIND: {e}"))?;
            // Bind before spawn so startup fails hard on port conflict (same as media).
            let listener = TcpListener::bind(bind)
                .await
                .map_err(|e| format!("CLUSTER_BIND {bind}: {e}"))?;
            let raft_c = mgr.raft.clone();
            let secret = config.secret.clone();
            let local_id = config.node_id;
            let tls_srv = tls_server.clone();
            let mgr_member = Arc::clone(&mgr);
            let is_member: network::MembershipFn =
                Arc::new(move |id| mgr_member.peer_in_membership(id));
            let mgr_sources = Arc::clone(&mgr);
            let is_member_source: network::MemberSourceFn =
                Arc::new(move |ip| mgr_sources.is_member_source_ip(ip));
            let mgr_proof = Arc::clone(&mgr);
            let verify_admin_proof: network::AdminProofFn =
                Arc::new(move |proof, payload| mgr_proof.verify_admin_proof(proof, payload));
            let write_forward = network::ClientWriteForwardCtx {
                secret: config.secret.clone(),
                local_id: config.node_id,
                meta: Arc::clone(&mgr.meta),
                tls_client: tls_client.clone(),
            };
            tokio::spawn(async move {
                if let Err(e) = network::serve_control_plane_listener_with_member_sources(
                    listener,
                    network::ControlPlaneListenerConfig {
                        secret,
                        local_id,
                        raft: raft_c,
                        on_join,
                        on_heartbeat,
                        on_admin,
                        on_stats,
                        is_member,
                        verify_admin_proof,
                        write_forward: Some(write_forward),
                        tls_server: tls_srv,
                    },
                    is_member_source,
                )
                .await
                {
                    crate::log_error!("Cluster control plane stopped: {e}");
                }
            });
        }

        let media_bind = config
            .media_socket_addr()
            .map_err(|e| format!("CLUSTER_MEDIA_BIND: {e}"))?;
        media.start(media_bind).await?;

        // Restore control/media peers from persisted Raft membership when resuming.
        mgr.restore_topology_from_membership(&sm_handle);

        if config.bootstrap {
            if db.raft_has_state() {
                // Existing voter restart — do not re-initialize OpenRaft storage.
                if let Some(ref join_addr) = config.join {
                    mgr.refresh_topology_from_any(join_addr).await?;
                } else {
                    // Best-effort recovery runs off the startup path: an
                    // unreachable peer must not delay the HTTP/RTMP listeners.
                    let recovery_mgr = Arc::clone(&mgr);
                    tokio::spawn(async move {
                        recovery_mgr.recover_missing_media_addrs().await;
                    });
                }
                if db.setting_get(BOOTSTRAP_SEEDED_SETTING).is_none() {
                    // raft_has_state() only proves raft.initialize() ran; a
                    // crash between that and the seed landing would otherwise
                    // permanently strand this node's pre-existing standalone
                    // streams/credentials outside the cluster. Finish the
                    // interrupted bootstrap — both steps are idempotent.
                    crate::log_warn!(
                        "Cluster: bootstrap node {} has Raft state but never finished seeding — completing it now",
                        config.node_id
                    );
                    if db.setting_get(CLUSTER_ID_SETTING).is_none() {
                        let cid = uuid::Uuid::new_v4().to_string();
                        raft.client_write(ClusterCommand::SetClusterId { id: cid })
                            .await
                            .map_err(|e| format!("set cluster_id: {e}"))?;
                    }
                    seed_from_local_db(&raft, &db).await?;
                    let _ = db.setting_set(BOOTSTRAP_SEEDED_SETTING, "1");
                }
                health.set_local(NodeHealthState::Ready);
                crate::log_info!(
                    "Cluster: resumed bootstrap node {} with existing Raft state",
                    config.node_id
                );
            } else {
                bootstrap_single_node(&raft, config.node_id, advertise.clone()).await?;
                tokio::time::sleep(Duration::from_millis(300)).await;
                if db.setting_get(CLUSTER_ID_SETTING).is_none() {
                    let cid = uuid::Uuid::new_v4().to_string();
                    raft.client_write(ClusterCommand::SetClusterId { id: cid })
                        .await
                        .map_err(|e| format!("set cluster_id: {e}"))?;
                }
                seed_from_local_db(&raft, &db).await?;
                let _ = db.setting_set(BOOTSTRAP_SEEDED_SETTING, "1");
                health.set_local(NodeHealthState::Ready);
                crate::log_info!(
                    "Cluster: initialized new cluster (node_id={})",
                    config.node_id
                );
            }
        } else if let Some(ref join_addr) = config.join {
            match join_action {
                JoinReseedAction::ResumeExisting => {
                    // Missing cluster_id already rejected before listeners start.
                    mgr.refresh_topology_from_any(join_addr).await?;
                    // A resumed learner must stay publish-gated; only promotion
                    // to voter clears the gate (reconciled in
                    // `prune_topology_to_membership`). The persisted membership
                    // is the only source available before the metrics loop
                    // starts; a missing/empty one keeps the learner gate.
                    let is_voter = mgr
                        .state_machine
                        .last_membership()
                        .membership()
                        .voter_ids()
                        .any(|id| id == config.node_id);
                    health.set_local(if is_voter {
                        NodeHealthState::Ready
                    } else {
                        NodeHealthState::Learner
                    });
                    crate::log_info!(
                        "Cluster: resuming existing member node {} (CLUSTER_JOIN set but local raft state present)",
                        config.node_id
                    );
                }
                JoinReseedAction::FreshJoin => {
                    health.set_local(NodeHealthState::Joining);
                    let (cluster_id, peers) = network::send_join(
                        join_addr,
                        &config.secret,
                        network::JoinRequestSpec {
                            node_id: config.node_id,
                            control_addr: advertise.clone(),
                            media_addr: media_advertise.clone(),
                            proof: config.join_proof.clone(),
                        },
                        tls_client.clone(),
                        config.allow_loopback_peer_addrs,
                    )
                    .await?;
                    let local_id = db.setting_get(CLUSTER_ID_SETTING);
                    verify_cluster_identity(local_id.as_deref(), &cluster_id)?;
                    if !cluster_id.is_empty() {
                        let _ = db.setting_set(CLUSTER_ID_SETTING, &cluster_id);
                    }
                    for p in peers {
                        if p.node_id == config.node_id {
                            continue;
                        }
                        let allow_loopback = config.allow_loopback_peer_addrs;
                        if let Err(reason) = crate::cluster::security::validate_cluster_peer_addr(
                            &p.control_addr,
                            allow_loopback,
                        ) {
                            crate::log_warn!(
                                "Cluster: ignoring join peer {} with rejected control address: {}",
                                p.node_id,
                                reason
                            );
                            continue;
                        }
                        if !p.media_addr.is_empty()
                            && let Err(reason) =
                                crate::cluster::security::validate_cluster_peer_addr(
                                    &p.media_addr,
                                    allow_loopback,
                                )
                        {
                            crate::log_warn!(
                                "Cluster: ignoring join peer {} with rejected media address: {}",
                                p.node_id,
                                reason
                            );
                            continue;
                        }
                        mgr.network.upsert_node(p.node_id, p.control_addr.clone());
                        mgr.meta
                            .set_addrs(p.node_id, p.control_addr.clone(), p.media_addr.clone());
                        let _ = mgr.media.connect_peer(p.node_id, &p.media_addr).await;
                        mgr.health.note_peer(
                            p.node_id,
                            NodeHealthState::Ready,
                            0.0,
                            Some(p.control_addr),
                            Some(p.media_addr),
                        );
                    }
                    health.set_local(NodeHealthState::Learner);
                    crate::log_info!(
                        "Cluster: node {} joined as learner via {join_addr}",
                        config.node_id
                    );
                }
            }
        }

        // A restart owns no publisher until the RTMP shards bind, so any
        // `stream_owners` row still naming this node is stale -- including
        // the ones whose `on_close` a shutdown drain left unapplied when it
        // hit its deadline (`server::drain_auth_worker_for_shutdown`).
        // `Db::open` already cleared their `publishers.active` flag, but the
        // ownership row is what blocks a publisher routed here from another
        // node, and the leader's failure sweep never fires for a node that
        // is UP rather than DOWN. Releasing them through Raft replays those
        // closes on this boot: the streams stay in the cluster and any node
        // can take them again. This runs before `ServerApp::run_until`
        // spawns the shards, so a publisher cannot have acquired one in
        // between.
        let stale_owners: Vec<(String, u64)> = db
            .stream_owner_list()
            .iter()
            .filter(|o| o.owner_node_id == config.node_id)
            .map(|o| (o.stream_id.clone(), o.epoch))
            .collect();
        if !stale_owners.is_empty() {
            // Queue the exact (stream_id, epoch) pairs instead of a blind
            // node-wide release: a follower cannot forward the write before
            // `register_session_hooks` supplies the admin proof token, and
            // the deferred retry may run after the shards have accepted a
            // fresh publisher. Epoch fencing makes the late release a no-op
            // for any stream this node re-acquired in the meantime.
            mgr.pending_stream_cleanups
                .lock()
                .extend(stale_owners.iter().cloned());
            mgr.retry_pending_stream_cleanups();
            if mgr.pending_stream_cleanups.lock().is_empty() {
                crate::log_info!(
                    "Cluster: released {} stream ownership row(s) left by a previous run",
                    stale_owners.len()
                );
            }
        }

        let bg = Arc::clone(&mgr);
        tokio::spawn(async move { bg.metrics_loop().await });
        let bg = Arc::clone(&mgr);
        tokio::spawn(async move { bg.health_loop().await });

        Ok(mgr)
    }

    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    pub fn media(&self) -> &Arc<MediaHub> {
        &self.media
    }

    pub fn ownership(&self) -> &Arc<OwnershipTracker> {
        &self.ownership
    }

    pub fn health(&self) -> &Arc<HealthTracker> {
        &self.health
    }

    pub fn admission(&self) -> &Arc<AdmissionController> {
        &self.admission
    }

    pub fn should_accept_new_play(&self) -> bool {
        self.admission.should_accept_new_play()
    }

    pub fn node_id(&self) -> NodeId {
        self.config.node_id
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    pub fn meta(&self) -> &Arc<ClusterMeta> {
        &self.meta
    }

    pub fn enqueue_export(&self, frame: ExportedFrame) {
        // Single ordered worker — do not spawn per-frame tasks (reorder risk).
        self.export_q.push(frame);
    }

    pub fn drain_injects(&self) -> Vec<InjectedFrame> {
        self.inject.drain()
    }

    /// Returns the default viewer applied by the state machine. Since its ID
    /// and fields are generated here (before propose) rather than read back
    /// from the local DB, the caller gets an authoritative value even when
    /// this node is a follower whose local apply may still be lagging behind
    /// the leader's commit.
    pub fn create_stream(&self, stream: &Stream) -> Result<StreamViewer, CoordError> {
        let viewer_id = crate::keygen::keygen_stream_key(crate::keygen::PREFIX_VIEWER_ID)
            .map_err(|e| CoordError::Cluster(format!("viewer id: {e}")))?;
        let default_viewer = StreamViewer {
            id: viewer_id,
            stream_id: stream.id.clone(),
            name: "Player 1".to_string(),
            play_key: stream.play_key.clone(),
            enabled: true,
            created_at: stream.created_at,
        };
        let delete_token = crate::keygen::keygen_delete_token()
            .unwrap_or_else(|_| crate::db::legacy_delete_token(&stream.id, &stream.publish_key));
        self.block_on_write_outcome(ClusterCommand::CreateStream {
            stream: stream.clone(),
            default_viewer: default_viewer.clone(),
            delete_token,
        })
        .map_err(WriteFailure::into_ambiguous_coord_error)?
        .into_coord_result()?;
        Ok(default_viewer)
    }

    pub fn begin_delete_stream(&self, id: &str) -> Result<(), CoordError> {
        self.begin_delete_stream_expecting(id, None, None)
    }

    /// Begin a delete that only applies while `expected_created_at` still
    /// matches the row it was accepted for.
    pub fn begin_delete_stream_expecting(
        &self,
        id: &str,
        expected_created_at: Option<i64>,
        expected_delete_token: Option<String>,
    ) -> Result<(), CoordError> {
        // Keep the "may still commit" distinction: the HTTP delete handler
        // must reconcile a dispatched-but-unconfirmed begin instead of
        // returning a definite 500 while the row stays disabled and pending.
        match self.block_on_write_outcome(ClusterCommand::BeginDeleteStream {
            id: id.to_string(),
            expected_created_at,
            expected_delete_token,
        }) {
            Ok(response) => response.into_coord_result(),
            Err(failure) => Err(failure.into_ambiguous_coord_error()),
        }
    }

    pub fn finalize_delete_stream(&self, id: &str) -> Result<(), CoordError> {
        self.block_on_write_outcome(ClusterCommand::FinalizeDeleteStream { id: id.to_string() })
            .map_err(WriteFailure::into_ambiguous_coord_error)?
            .into_coord_result()
    }

    pub fn set_stream_enabled(&self, id: &str, enabled: bool) -> Result<(), CoordError> {
        self.block_on_write(ClusterCommand::SetStreamEnabled {
            id: id.to_string(),
            enabled,
            preserve_pending_delete: false,
        })?
        .into_coord_result()
    }

    /// Disable (or enable) a stream without clearing `pending_delete`.
    pub fn set_stream_enabled_preserving_pending_delete(
        &self,
        id: &str,
        enabled: bool,
    ) -> Result<(), CoordError> {
        self.block_on_write(ClusterCommand::SetStreamEnabled {
            id: id.to_string(),
            enabled,
            preserve_pending_delete: true,
        })?
        .into_coord_result()
    }

    pub fn create_viewer(&self, viewer: &StreamViewer) -> Result<(), CoordError> {
        self.block_on_write(ClusterCommand::CreateViewer {
            viewer: viewer.clone(),
        })?
        .into_coord_result()
    }

    pub fn delete_viewer(&self, stream_id: &str, viewer_id: &str) -> Result<(), CoordError> {
        self.block_on_write(ClusterCommand::DeleteViewer {
            stream_id: stream_id.to_string(),
            viewer_id: viewer_id.to_string(),
        })?
        .into_coord_result()
    }

    pub fn set_api_token(&self, token: &str) -> Result<(), CoordError> {
        self.block_on_write(ClusterCommand::SetApiToken {
            token: token.to_string(),
        })?
        .into_coord_result()
    }

    pub fn acquire_stream_owner(
        &self,
        stream_id: &str,
        node_id: u64,
        epoch: u64,
        acquired_at: i64,
    ) -> Result<u64, CoordError> {
        if matches!(
            self.health.local(),
            NodeHealthState::Isolated | NodeHealthState::Down | NodeHealthState::Leaving
        ) {
            return Err(CoordError::Cluster(
                "node cannot acquire ownership without quorum".into(),
            ));
        }
        if !self.admission.should_accept_new_publish() {
            return Err(CoordError::Cluster(
                "node is draining; refusing new publish ownership".into(),
            ));
        }
        // Snapshot before the Raft write: an apply-effect health tick can update
        // the tracker while we wait, so a post-write get() may already see the
        // new owner and skip the prior remote unsubscribe.
        let previous = self.ownership.get(stream_id);
        let resp = match self.block_on_write_outcome(ClusterCommand::AcquireStreamOwner {
            stream_id: stream_id.to_string(),
            node_id,
            epoch,
            acquired_at,
        }) {
            Ok(resp) => resp,
            Err(WriteFailure::Undispatched(e)) => {
                // The write never reached the cluster, so it can never
                // commit: there is no ghost owner to reconcile.
                return Err(e);
            }
            Err(WriteFailure::Dispatched(e)) => {
                // The caller gives up on this acquire, but the write may
                // still commit later; check on the next health tick and
                // release it if it does, rather than leaving a ghost owner
                // no local publisher is actually using.
                //
                // Every dispatched write is ambiguous, not just the local 2s
                // deadline: a write forwarded to the leader that fails with
                // a transport error after the leader already committed
                // leaves the same ghost row, and that row blocks the stream
                // for every other node until this node restarts. An
                // explicit state-machine verdict (Conflict/NotFound) is
                // the only unambiguous rejection — and it is reported
                // through the successful response, not as an error here.
                self.queue_ambiguous_acquire(stream_id.to_string(), node_id, acquired_at);
                return Err(e);
            }
        };
        let epoch = resp.into_owner_epoch()?;
        self.ownership.set(stream_id, node_id, epoch);
        self.ownership.advance_past(epoch);
        self.unsubscribe_captured_remote_owners(&[(stream_id.to_string(), previous)]);
        self.resubscribe_active_players(&[stream_id.to_string()]);
        crate::log_info!("Cluster: stream {stream_id} acquired by node {node_id} epoch={epoch}");
        Ok(epoch)
    }

    pub fn release_stream_owner(&self, stream_id: &str, epoch: u64) -> Result<(), CoordError> {
        self.block_on_write(ClusterCommand::ReleaseStreamOwner {
            stream_id: stream_id.to_string(),
            epoch,
        })?
        .into_coord_result()?;
        // The state machine treats a release whose epoch no longer matches the
        // stored row as an idempotent success, so only drop the tracker entry
        // while it still records the epoch this release targeted — a delayed
        // or retried release of a superseded epoch must not clear a newer
        // owner's entry.
        if self.ownership.clear_if_epoch(stream_id, epoch) {
            self.refresh_subscriptions_for(&[stream_id.to_string()]);
        }
        Ok(())
    }

    /// Release every ownership row of `node_id`, returning the epoch fence used.
    pub fn release_owners_for_node_with_fence(
        &self,
        node_id: u64,
    ) -> Result<u64, NodeReleaseError> {
        // Fence the release by the highest epoch this node owned *now*: a row
        // the rejoining node acquires afterwards carries a higher Raft epoch
        // and survives the (possibly delayed) retry.
        let fence = match self.db.stream_owner_list_result() {
            Ok(owners) => owners
                .iter()
                .filter(|o| o.owner_node_id == node_id)
                .map(|o| o.epoch)
                .max()
                .unwrap_or(0),
            Err(e) => {
                // Ownership epochs are Raft log indexes, so the current log
                // index is at least as high as every row that exists now and
                // lower than any later acquisition. Abandoning the cleanup
                // here would strand the rows forever (the caller also drops
                // the peer's DOWN state), so fall back to that safe fence.
                let fence = self.ownership_fence_upper_bound();
                crate::log_warn!(
                    "Cluster: ownership rows for node {node_id} unreadable ({e}); \
                     fencing the release at the log index {fence}"
                );
                fence
            }
        };
        let applied = self
            .release_owners_for_node_fenced(node_id, fence)
            .map_err(|error| NodeReleaseError { fence, error })?;
        // The fence above comes from this node's local view and can be lower
        // than rows already committed for the node (a follower that has not
        // applied them yet). The release's own apply index is an exact upper
        // bound for every row that existed when it was appended, so one repair
        // pass at index-1 removes those leftovers; a row the node acquires
        // after the release carries a higher epoch and survives. Old leaders
        // that do not report the index return 0 and are left to the fenced
        // retry path.
        if applied > 1 {
            let repair_fence = applied - 1;
            if let Err(error) = self.release_owners_for_node_fenced(node_id, repair_fence) {
                crate::log_warn!(
                    "Cluster: repair release for node {node_id} (epoch <= {repair_fence}) \
                     failed: {error:?}"
                );
                return Err(NodeReleaseError {
                    fence: repair_fence,
                    error,
                });
            }
        }
        Ok(fence)
    }

    /// Release every ownership row of `node_id` (coordinator API).
    pub fn release_owners_for_node(&self, node_id: u64) -> Result<(), CoordError> {
        self.release_owners_for_node_with_fence(node_id)
            .map(|_| ())
            .map_err(|e| e.error)
    }

    /// Upper bound on every ownership epoch that can be stored right now.
    ///
    /// Epochs are Raft log indexes, so the last log index covers every applied
    /// acquisition while a later one is guaranteed a strictly higher index.
    fn ownership_fence_upper_bound(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .unwrap_or(0)
    }

    /// Release every ownership row of `node_id` whose epoch is at most `fence`.
    ///
    /// Returns the Raft apply index of the release, or 0 when the leader did
    /// not report one (mixed-version cluster).
    fn release_owners_for_node_fenced(&self, node_id: u64, fence: u64) -> Result<u64, CoordError> {
        let affected: Vec<String> = match self.db.stream_owner_list_result() {
            Ok(owners) => owners
                .into_iter()
                .filter(|o| o.owner_node_id == node_id && o.epoch <= fence)
                .map(|o| o.stream_id)
                .collect(),
            Err(e) => {
                // The fenced write below is authoritative; only the local
                // side effects need a stream list, and the tracker snapshot
                // names the streams this node believed the peer owned.
                crate::log_warn!(
                    "Cluster: cannot list owners before releasing node {node_id} ({e}); \
                     using the local tracker snapshot"
                );
                self.ownership.streams_for_node(node_id)
            }
        };
        // Snapshot prior owners before clear/hydrate so we can unsubscribe from
        // the remote peers that actually held fan-out refs.
        // Snapshot before the Raft write (same race as acquire_stream_owner).
        let previous: Vec<(String, Option<(u64, u64)>)> = affected
            .iter()
            .map(|sid| (sid.clone(), self.ownership.get(sid)))
            .collect();
        let response = self.block_on_write(ClusterCommand::ReleaseOwnersForNode {
            node_id,
            max_epoch: fence,
        })?;
        let applied = match response {
            ClusterResponse::Released(index) => index,
            other => {
                other.into_coord_result()?;
                0
            }
        };
        self.ownership.clear_for_node(node_id);
        // The release itself must not be retried: a later retry would run
        // unfenced after the node re-joined and could delete its new rows, so
        // a failed hydration only logs and keeps the cleared tracker.
        if let Err(e) = self.refresh_ownership_from_db() {
            crate::log_error!(
                "Cluster: ownership refresh after releasing node {node_id} failed: {e:?}"
            );
        }
        self.unsubscribe_captured_remote_owners(&previous);
        self.resubscribe_active_players(&affected);
        Ok(applied)
    }

    /// Re-hydrate the local ownership tracker from SQLite.
    ///
    /// A failed read must not be treated as "no owners": hydrating from an
    /// empty list would stamp exports with epoch 0 and make receivers fence
    /// them until the next successful sync.
    fn refresh_ownership_from_db(&self) -> Result<(), CoordError> {
        let generation = self.ownership.generation();
        let owners = self
            .db
            .stream_owner_list_result()
            .map_err(CoordError::Cluster)?;
        if !self
            .ownership
            .hydrate_from_if_unchanged(&owners, generation)
        {
            return Err(CoordError::Cluster(
                "ownership tracker changed while refreshing from DB".into(),
            ));
        }
        Ok(())
    }

    /// Retry the epoch-fenced release of stale ownership rows queued by
    /// [`Self::start`] (see `pending_stream_cleanups`). A stream this node
    /// re-acquired after restart carries a newer epoch, so the state machine
    /// treats the stale release as an idempotent no-op and the fresh row
    /// survives; the ownership tracker is re-hydrated instead of cleared for
    /// the same reason.
    ///
    /// At most [`PENDING_STREAM_CLEANUP_BATCH`] rows are submitted per call:
    /// each write can block up to the 2s Raft timeout, so an unbounded drain
    /// of hundreds of stale rows could block startup or the heartbeat loop
    /// long enough for peers to fence this node.
    fn retry_pending_stream_cleanups(&self) {
        let pending: Vec<(String, u64)> = self
            .pending_stream_cleanups
            .lock()
            .iter()
            .take(PENDING_STREAM_CLEANUP_BATCH)
            .cloned()
            .collect();
        let mut released: Vec<String> = Vec::new();
        for (stream_id, epoch) in pending {
            match self
                .block_on_write(ClusterCommand::ReleaseStreamOwner {
                    stream_id: stream_id.clone(),
                    epoch,
                })
                .and_then(|resp| resp.into_coord_result())
            {
                Ok(()) => {
                    self.pending_stream_cleanups
                        .lock()
                        .remove(&(stream_id.clone(), epoch));
                    crate::log_info!(
                        "Cluster: released stale ownership of {stream_id} (epoch {epoch}) left by a previous run"
                    );
                    released.push(stream_id);
                }
                Err(e) => crate::log_warn!(
                    "Cluster: stale ownership cleanup for {stream_id} (epoch {epoch}): {e:?}"
                ),
            }
        }
        if !released.is_empty() {
            if let Err(e) = self.refresh_ownership_from_db() {
                crate::log_error!("Cluster: ownership refresh after stale cleanup failed: {e:?}");
            } else {
                self.refresh_subscriptions_for(&released);
            }
        }
    }

    fn block_on_write(&self, cmd: ClusterCommand) -> Result<ClusterResponse, CoordError> {
        self.block_on_write_outcome(cmd)
            .map_err(WriteFailure::into_coord_error)
    }

    /// Like [`Self::block_on_write`], but tells apart a write that never
    /// reached the cluster — and can therefore never commit — from one that
    /// was dispatched and may still land.
    fn block_on_write_outcome(&self, cmd: ClusterCommand) -> Result<ClusterResponse, WriteFailure> {
        // Admin proof is only needed when forwarding to a remote leader.
        // Local-leader `raft.client_write` must not depend on session_hooks —
        // health_loop / ownership can run before `register_session_hooks`.
        let raft = self.raft.clone();
        let secret = self.config.secret.clone();
        let local_id = self.config.node_id;
        let meta = Arc::clone(&self.meta);
        let tls_client = self.tls_client.clone();
        let api_token = self
            .session_hooks
            .lock()
            .as_ref()
            .map(|h| h.api_token.read().clone())
            .filter(|t| !t.is_empty());
        // One deadline bounds the local write and every forwarded phase.
        let deadline = tokio::time::Instant::now() + RAFT_WRITE_TIMEOUT;
        let fut = async move {
            use openraft::error::{ClientWriteError, RaftError};

            match tokio::time::timeout_at(deadline, raft.client_write(cmd.clone())).await {
                Err(_) => Err(WriteFailure::Dispatched(CoordError::Cluster(
                    RAFT_WRITE_TIMEOUT_MSG.into(),
                ))),
                Ok(Ok(resp)) => Ok(resp.data),
                Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(ftl)))) => {
                    // The leader has not seen this write yet: everything that
                    // fails before the forward below leaves the write
                    // undispatched, so it can never commit.
                    let token = api_token.ok_or_else(|| {
                        WriteFailure::Undispatched(CoordError::Cluster(
                            "API token unavailable for cluster admin write".into(),
                        ))
                    })?;
                    let req = serde_json::to_value(&cmd).map_err(|e| {
                        WriteFailure::Undispatched(CoordError::Cluster(e.to_string()))
                    })?;
                    let req_str = serde_json::to_string(&req).map_err(|e| {
                        WriteFailure::Undispatched(CoordError::Cluster(e.to_string()))
                    })?;
                    let proof = Self::mint_fresh_admin_proof(&token, &req_str);
                    let addr = ftl
                        .leader_node
                        .map(|n| n.addr)
                        .or_else(|| {
                            ftl.leader_id
                                .and_then(|id| meta.get(id).map(|(ctrl, _)| ctrl))
                        })
                        .ok_or_else(|| {
                            WriteFailure::Undispatched(CoordError::Cluster(
                                "no leader available to forward write".into(),
                            ))
                        })?;
                    // Connect/auth failures never reached the leader; write or
                    // response failures may still commit, so keep the outcome.
                    match network::send_client_write_outcome(
                        &addr, &secret, local_id, cmd, proof, tls_client, deadline,
                    )
                    .await
                    {
                        Ok(response) => Ok(response),
                        Err(network::ClientWriteSendError::Undispatched(e)) => {
                            Err(WriteFailure::Undispatched(CoordError::Cluster(e)))
                        }
                        Err(network::ClientWriteSendError::Dispatched(e)) => {
                            Err(WriteFailure::Dispatched(CoordError::Cluster(e)))
                        }
                    }
                }
                Ok(Err(e)) => Err(WriteFailure::Dispatched(CoordError::Cluster(format!(
                    "raft write: {e}"
                )))),
            }
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| self.rt_handle.block_on(fut))
        } else {
            self.rt_handle.block_on(fut)
        }
    }

    fn peer_in_membership(&self, node_id: NodeId) -> bool {
        if let Some(rm) = self.last_metrics.lock().as_ref() {
            return rm
                .membership_config
                .membership()
                .nodes()
                .any(|(id, _)| *id == node_id);
        }
        self.state_machine
            .last_membership()
            .membership()
            .nodes()
            .any(|(id, _)| *id == node_id)
    }

    pub async fn drain_node(&self, node_id: NodeId) -> Result<(), String> {
        if node_id == self.config.node_id {
            self.admission.force_drain();
            return Ok(());
        }
        let proof = self.admin_action_proof(&format!("AdminDrain:{node_id}"))?;
        self.forward_admin(
            node_id,
            network::ControlMessage::AdminDrain { node_id, proof },
        )
        .await
    }

    pub async fn resume_node(&self, node_id: NodeId) -> Result<(), String> {
        if node_id == self.config.node_id {
            self.admission.force_resume();
            return Ok(());
        }
        let proof = self.admin_action_proof(&format!("AdminResume:{node_id}"))?;
        self.forward_admin(
            node_id,
            network::ControlMessage::AdminResume { node_id, proof },
        )
        .await
    }

    pub async fn remove_peer(&self, node_id: NodeId) -> Result<(), String> {
        // Commit the membership removal first. Releasing ownership before
        // this could commit lets other nodes reclaim (and start publishing)
        // streams while a failed membership change left `node_id` still a
        // full cluster member — possibly still publishing them locally under
        // its now-stale epoch.
        self.change_membership_forwarded(ChangeMembers::RemoveVoters(
            std::collections::BTreeSet::from([node_id]),
        ))
        .await
        .map_err(|e| format!("remove node: {e}"))?;
        // `RemoveVoters` only unlinks ids that appear in a voter config, so a
        // node still registered as a learner (the normal state after
        // `accept_join` -> `add_learner`, since promotion is an explicit
        // operator POST) survives it and keeps receiving log replication.
        // `RemoveNodes` drops it from the membership's node map; it is a no-op
        // for a voter `RemoveVoters` already unlinked.
        //
        // Best-effort on purpose: when the caller removes *itself*, the first
        // write has already dropped it from membership, so the control-plane
        // handler on the leader rejects the forwarded second write ("peer not
        // in membership") and openraft cannot re-propose it locally either.
        // The voter removal is committed at that point, so failing here would
        // report a removal that did happen as an error and skip the cleanup
        // below — leaving ownership rows and media/topology state behind.
        if let Err(e) = self
            .change_membership_forwarded(ChangeMembers::RemoveNodes(
                std::collections::BTreeSet::from([node_id]),
            ))
            .await
        {
            crate::log_warn!(
                "Cluster: node {node_id} removed as a voter but unlinking it from the \
                 membership node map failed ({e}); it may keep receiving log replication"
            );
        }
        match self.release_owners_for_node_with_fence(node_id) {
            Ok(_) => {
                self.pending_node_cleanups
                    .lock()
                    .retain(|(queued, _)| *queued != node_id);
            }
            Err(NodeReleaseError { fence, error }) => {
                crate::log_warn!(
                    "Cluster: node {node_id} removed from membership but releasing its stream \
                     ownership failed ({error:?}); queuing fenced cleanup (epoch <= {fence})"
                );
                self.pending_node_cleanups.lock().insert((node_id, fence));
            }
        }
        self.media.disconnect_peer(node_id);
        self.meta.remove(node_id);
        self.health.remove(node_id);
        self.network.nodes.write().remove(&node_id);
        self.joins_awaiting_membership.lock().remove(&node_id);
        self.drop_peer_heartbeat_caches(node_id);
        crate::log_info!("Cluster: removed node {node_id}");
        Ok(())
    }

    /// Drop every heartbeat-derived per-peer cache for `node_id`.
    ///
    /// These maps are keyed by node id only and are not covered by the other
    /// cleanup paths: `prune_topology_to_membership` iterates `meta` (already
    /// pruned by the time this runs), and the leader DOWN-grace sweep needs a
    /// `down_since` entry that `HealthTracker::remove` deletes. Without this
    /// the removed node's last counts keep counting against cluster-wide
    /// session/viewer limits and stats until the process restarts.
    fn drop_peer_heartbeat_caches(&self, node_id: NodeId) {
        self.peer_session_counts.lock().remove(&node_id);
        self.peer_stream_players.lock().remove(&node_id);
        self.peer_viewer_players.lock().remove(&node_id);
        self.heartbeat_failures.lock().remove(&node_id);
        self.rejected_peer_addrs
            .lock()
            .retain(|(id, _), _| *id != node_id);
    }

    /// Apply a peer heartbeat payload.
    ///
    /// Liveness is *not* taken from the peer's advertised `health`: a
    /// heartbeat claiming `DOWN`/`ISOLATED` would otherwise arm `down_since`
    /// (and thus the leader's ownership release) or drop a live voter from
    /// `alive_voters`. Both are derived locally — DOWN from heartbeat
    /// timeliness in [`HealthTracker::sweep_stale`], ISOLATED from this
    /// node's own voter view. On a plaintext cluster the authenticated peer
    /// identity is only the `node_id` the client claims, so a
    /// `CLUSTER_SECRET` holder could forge either. Benign admission states,
    /// load and session counts are still accepted as hints (counts are
    /// filtered for freshness by [`Self::remote_stream_session_count`]).
    fn note_peer_heartbeat(&self, info: network::HeartbeatInfo) {
        if !self.peer_in_membership(info.node_id) {
            return;
        }
        // The new member's first heartbeat proves it learned the outcome of
        // its join, so its one-time join proof can be spent now.
        self.burn_pending_join_proof(info.node_id);
        let state = NodeHealthState::from_heartbeat(&info.health);
        let known_addrs = self.meta.get(info.node_id);
        let (ctrl, media_a) = heartbeat_routing_addrs(
            self.config.tls_enabled,
            &info.control_addr,
            &info.media_addr,
            known_addrs.as_ref().map(|(c, m)| (c.as_str(), m.as_str())),
        );
        self.health.note_peer(
            info.node_id,
            state,
            info.load,
            ctrl.clone(),
            media_a.clone(),
        );
        self.health.set_peer_name(
            info.node_id,
            info.node_name
                .filter(|name| super::config::is_valid_node_name(name)),
        );
        if self.config.tls_enabled
            && let (Some(c), Some(m)) = (ctrl.as_ref(), media_a.as_ref())
        {
            let allow_loopback = self.config.allow_loopback_peer_addrs;
            match (
                crate::cluster::security::validate_cluster_peer_addr(c, allow_loopback),
                crate::cluster::security::validate_cluster_peer_addr(m, allow_loopback),
            ) {
                (Ok(()), Ok(())) => {
                    self.rejected_peer_addrs.lock().remove(&(info.node_id, 0));
                    self.meta.set_addrs(info.node_id, c.clone(), m.clone());
                    self.network.upsert_node(info.node_id, c.clone());
                }
                (control, media) => {
                    let signature = format!("{c}|{m}");
                    if note_rejected_peer_addr(
                        &self.rejected_peer_addrs,
                        info.node_id,
                        0,
                        &signature,
                    ) {
                        if let Err(reason) = &control {
                            crate::log_warn!(
                                "Cluster: ignoring heartbeat control address for node {}: {}",
                                info.node_id,
                                reason
                            );
                        }
                        if let Err(reason) = &media {
                            crate::log_warn!(
                                "Cluster: ignoring heartbeat media address for node {}: {}",
                                info.node_id,
                                reason
                            );
                        }
                    }
                }
            }
        }
        // Dial known membership media addrs in both TLS and plaintext.
        // Plaintext still must not `set_addrs` from advertised values;
        // `media_a` is already the trusted join/topology address.
        if let Some(m) = media_a {
            let allow_loopback = self.config.allow_loopback_peer_addrs;
            if let Err(reason) =
                crate::cluster::security::validate_cluster_peer_addr(&m, allow_loopback)
            {
                if note_rejected_peer_addr(&self.rejected_peer_addrs, info.node_id, 1, &m) {
                    crate::log_warn!(
                        "Cluster: skipping media dial for node {}: {}",
                        info.node_id,
                        reason
                    );
                }
            } else {
                self.rejected_peer_addrs.lock().remove(&(info.node_id, 1));
                let hub = Arc::clone(&self.media);
                let mid = info.node_id;
                tokio::spawn(async move {
                    let _ = hub.connect_peer(mid, &m).await;
                });
            }
        }
        // Plaintext clustering explicitly uses possession of CLUSTER_SECRET
        // plus Raft membership as its trust boundary; mTLS strengthens that
        // boundary with per-node certificate identity. Keep session counts in
        // both modes because cluster-wide stats, viewer limits and drain/delete
        // accounting depend on these heartbeat caches. They are hints: the
        // delete drain in the HTTP layer ignores stale peers (see
        // `remote_stream_session_count`) and liveness never depends on them.
        self.peer_session_counts
            .lock()
            .insert(info.node_id, (info.publishers, info.players));
        self.peer_stream_players
            .lock()
            .insert(info.node_id, info.stream_players.into_iter().collect());
        self.peer_viewer_players
            .lock()
            .insert(info.node_id, info.viewer_players.into_iter().collect());
        // `remove_peer` may have run after the membership check at the top of
        // this callback: it commits the membership change, then clears `meta`
        // and the caches. If this heartbeat inserted its caches after that
        // cleanup, the id is no longer in membership and the entries would
        // otherwise survive unprunable (the topology prune only walks `meta`).
        if !self.peer_in_membership(info.node_id) {
            self.drop_peer_heartbeat_caches(info.node_id);
        }
    }

    /// True when `ip` is the source address of a configured cluster
    /// member/peer.
    ///
    /// Control-plane RPCs each open a fresh connection, so the pre-auth
    /// connection budget must reserve capacity for member traffic: a flood of
    /// half-open unauthenticated sockets would otherwise consume every accept
    /// slot, stall heartbeats/Raft and fence live nodes. Advertised and join
    /// addresses are validated literal socket addresses, so this is a plain
    /// comparison against the topology this node already trusts.
    fn is_member_source_ip(&self, ip: std::net::IpAddr) -> bool {
        let ip = ip.to_canonical();
        let ours = [
            self.config.advertise_control(),
            self.config.advertise_media(),
        ];
        let peers = self.meta.all();
        ours.iter()
            .chain(
                peers
                    .iter()
                    .flat_map(|(_, control, media)| [control, media]),
            )
            .any(|addr| {
                addr.parse::<std::net::SocketAddr>()
                    .is_ok_and(|sa| sa.ip().to_canonical() == ip)
            })
    }

    pub async fn promote_learner(&self, node_id: NodeId) -> Result<(), String> {
        self.change_membership_forwarded(ChangeMembers::AddVoterIds(
            std::collections::BTreeSet::from([node_id]),
        ))
        .await
        .map_err(|e| format!("promote: {e}"))?;
        crate::log_info!("Cluster: node {node_id} promoted to voter");
        Ok(())
    }

    /// Run `change_membership` locally or forward to the current leader.
    async fn change_membership_forwarded(
        &self,
        change: ChangeMembers<NodeId, BasicNode>,
    ) -> Result<(), String> {
        use openraft::error::{ClientWriteError, RaftError};

        let proof = self.membership_admin_proof(&change)?;

        match self.raft.change_membership(change.clone(), false).await {
            Ok(_) => Ok(()),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(ftl))) => {
                let leader_addr = ftl
                    .leader_node
                    .map(|n| n.addr)
                    .or_else(|| {
                        ftl.leader_id
                            .and_then(|id| self.meta.get(id).map(|(ctrl, _)| ctrl))
                    })
                    .ok_or_else(|| "forward_to_leader: no leader address available".to_string())?;
                network::send_change_membership(
                    &leader_addr,
                    &self.config.secret,
                    self.config.node_id,
                    change,
                    proof,
                    self.tls_client.clone(),
                )
                .await
            }
            Err(e) => Err(e.to_string()),
        }
    }

    pub fn mint_join_proof(
        &self,
        node_id: NodeId,
        control_addr: &str,
        media_addr: &str,
    ) -> Result<String, String> {
        let allow_loopback = self.config.allow_loopback_peer_addrs;
        crate::cluster::security::validate_cluster_peer_addr(control_addr, allow_loopback)?;
        crate::cluster::security::validate_cluster_peer_addr(media_addr, allow_loopback)?;
        let payload =
            crate::cluster::security::join_admin_proof_payload(node_id, control_addr, media_addr);
        self.admin_action_proof(&payload)
    }

    fn membership_admin_proof(
        &self,
        change: &ChangeMembers<NodeId, BasicNode>,
    ) -> Result<String, String> {
        let req = serde_json::to_string(change).map_err(|e| e.to_string())?;
        self.admin_action_proof(&req)
    }

    fn admin_action_proof(&self, payload: &str) -> Result<String, String> {
        let token = self
            .session_hooks
            .lock()
            .as_ref()
            .map(|h| h.api_token.read().clone())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| "API token unavailable for cluster admin action".to_string())?;
        Ok(Self::mint_fresh_admin_proof(&token, payload))
    }

    /// Mint a unique proof for each admin attempt. The nonce is bound into the
    /// API-token proof so an exact captured proof cannot be re-randomized by an
    /// attacker, while a legitimate retry gets a different replay-cache key.
    fn mint_fresh_admin_proof(api_token: &str, payload: &str) -> String {
        let nonce = hex::encode(crate::cluster::security::auth_nonce());
        let signed_payload = format!("{nonce}:{payload}");
        let mac = crate::cluster::security::admin_proof(api_token, &signed_payload);
        format!("{nonce}.{mac}")
    }

    fn admin_proof_signature_valid(api_token: &str, payload: &str, proof: &str) -> bool {
        let Some((nonce, mac)) = proof.split_once('.') else {
            return false;
        };
        if nonce.len() != 32
            || hex::decode(nonce)
                .map(|decoded| decoded.len() != 16)
                .unwrap_or(true)
        {
            return false;
        }
        let signed_payload = format!("{nonce}:{payload}");
        crate::cluster::security::secrets_equal(
            &crate::cluster::security::admin_proof(api_token, &signed_payload),
            mac,
        )
    }

    fn purge_expired_admin_proofs(guard: &mut HashMap<String, Instant>, now: Instant) {
        guard.retain(|_, seen_at| {
            now.checked_duration_since(*seen_at)
                .is_none_or(|age| age < ADMIN_PROOF_REPLAY_TTL)
        });
    }

    fn verify_admin_proof(&self, proof: &str, payload: &str) -> bool {
        if proof.is_empty() {
            return false;
        }
        let binding = self.session_hooks.lock();
        let Some(hooks) = binding.as_ref() else {
            return false;
        };
        let token = hooks.api_token.read();
        if token.is_empty() {
            return false;
        }
        if !Self::admin_proof_signature_valid(&token, payload, proof) {
            return false;
        }
        let mut used = self.used_admin_proofs.lock();
        let now = Instant::now();
        Self::purge_expired_admin_proofs(&mut used, now);
        if used.contains_key(proof) {
            return false;
        }
        // A join proof is a configured one-time capability. Keep it retryable
        // until the joining node has learned the outcome; accept_join()
        // defers the spending to the new member's first heartbeat. Other
        // admin attempts mint a fresh nonce on each retry, so they can be
        // consumed immediately here.
        if !payload.starts_with("Join:") {
            used.insert(proof.to_string(), now);
        }
        true
    }

    fn consume_admin_proof(&self, proof: &str) {
        let mut used = self.used_admin_proofs.lock();
        let now = Instant::now();
        Self::purge_expired_admin_proofs(&mut used, now);
        used.insert(proof.to_string(), now);
    }

    /// Record a join proof that must not be spent yet.
    ///
    /// The membership change is already committed when the join is accepted,
    /// but the `JoinResponse` can still be lost on the way back. The joiner's
    /// proof is a static `CLUSTER_JOIN_PROOF` configuration value: spending it
    /// here would leave the joiner unable to retry its join until the replay
    /// TTL expires, so a lost response would strand the node for minutes.
    /// The proof is spent only once the new member is observed alive — its
    /// first heartbeat proves it learned the outcome.
    fn defer_join_proof_burn(&self, node_id: NodeId, proof: String) {
        let mut pending = self.pending_join_proofs.lock();
        Self::spend_expired_join_proofs(self, &mut pending, Instant::now());
        if let Some((superseded, _)) = pending.insert(node_id, (proof.clone(), Instant::now())) {
            // A superseded, different proof must not stay replayable until the
            // TTL: spend it now. (An identical value is the same capability,
            // already represented by the new pending entry.)
            if superseded != proof {
                let now = Instant::now();
                let mut used = self.used_admin_proofs.lock();
                Self::purge_expired_admin_proofs(&mut used, now);
                used.insert(superseded, now);
            }
        }
    }

    /// Spend the deferred join proof of a node that has just been seen alive.
    fn burn_pending_join_proof(&self, node_id: NodeId) {
        let entry = self.pending_join_proofs.lock().remove(&node_id);
        let Some((proof, _queued_at)) = entry else {
            return;
        };
        crate::log_info!("Cluster: node {node_id} confirmed its join; spending its join proof");
        self.consume_admin_proof(&proof);
    }

    /// Spend the join proofs whose node never confirmed the join.
    fn expire_pending_join_proofs(&self) {
        let mut pending = self.pending_join_proofs.lock();
        Self::spend_expired_join_proofs(self, &mut pending, Instant::now());
    }

    /// Spend the join proofs whose node never confirmed the join.
    ///
    /// A proof that stays unconfirmed for longer than the replay TTL is spent
    /// anyway: the joiner that presented it never came alive, and leaving the
    /// capability usable for longer than the TTL would weaken the one-time
    /// protection a spent proof gives against a captured join request.
    fn spend_expired_join_proofs(
        &self,
        pending: &mut HashMap<NodeId, (String, Instant)>,
        now: Instant,
    ) {
        let expired: Vec<(NodeId, String)> = pending
            .iter()
            .filter(|(_, (_, queued_at))| {
                now.checked_duration_since(*queued_at)
                    .is_none_or(|age| age >= ADMIN_PROOF_REPLAY_TTL)
            })
            .map(|(id, (proof, _))| (*id, proof.clone()))
            .collect();
        for (id, _) in &expired {
            pending.remove(id);
        }
        for (_, proof) in expired {
            crate::log_warn!(
                "Cluster: join proof was never confirmed by the joining node; spending it"
            );
            let mut used = self.used_admin_proofs.lock();
            Self::purge_expired_admin_proofs(&mut used, now);
            used.insert(proof, now);
        }
    }

    async fn forward_admin(
        &self,
        node_id: NodeId,
        msg: network::ControlMessage,
    ) -> Result<(), String> {
        let addr = self
            .meta
            .get(node_id)
            .map(|(c, _)| c)
            .or_else(|| {
                self.network
                    .nodes
                    .read()
                    .get(&node_id)
                    .map(|n| n.addr.clone())
            })
            .ok_or_else(|| format!("unknown node {node_id}"))?;
        network::send_admin(
            &addr,
            &self.config.secret,
            self.config.node_id,
            msg,
            self.tls_client.clone(),
        )
        .await
    }

    fn record_joined_peer_addresses(&self, node_id: NodeId, control_addr: &str, media_addr: &str) {
        self.network.upsert_node(node_id, control_addr.to_string());
        self.meta
            .set_addrs(node_id, control_addr.to_string(), media_addr.to_string());
        self.joins_awaiting_membership
            .lock()
            .insert(node_id, Instant::now());
    }

    /// Forwards a join/rejoin to the current leader, which re-runs the same
    /// membership/liveness pre-check with its own health view. Records the
    /// peer's addresses and consumes the proof only when the leader accepted
    /// the join. Used by both the new-learner and fenced-rejoin paths when
    /// this node is a follower.
    async fn forward_join_to_leader(
        &self,
        ftl: openraft::error::ForwardToLeader<crate::cluster::raft::TypeConfig>,
        node_id: NodeId,
        control_addr: String,
        media_addr: String,
        proof: String,
    ) -> Result<(String, Vec<JoinPeerInfo>), String> {
        let leader_addr = ftl
            .leader_node
            .map(|n| n.addr)
            .or_else(|| {
                ftl.leader_id
                    .and_then(|id| self.meta.get(id).map(|(ctrl, _)| ctrl))
            })
            .ok_or_else(|| "forward_to_leader: no leader address available".to_string())?;
        let proof_for_cache = proof.clone();
        let control_for_meta = control_addr.clone();
        let media_for_meta = media_addr.clone();
        let result = network::forward_join(
            &leader_addr,
            &self.config.secret,
            self.config.node_id,
            node_id,
            control_addr,
            media_addr,
            proof,
            self.tls_client.clone(),
        )
        .await;
        if result.is_ok() {
            self.record_joined_peer_addresses(node_id, &control_for_meta, &media_for_meta);
            // The joiner may never learn the outcome (a lost JoinResponse),
            // so the proof stays spendable until the new member is seen alive.
            self.defer_join_proof_burn(node_id, proof_for_cache);
        }
        result
    }

    pub async fn accept_join(
        &self,
        node_id: NodeId,
        control_addr: String,
        media_addr: String,
        proof: String,
    ) -> Result<(String, Vec<JoinPeerInfo>), String> {
        let allow_loopback = self.config.allow_loopback_peer_addrs;
        crate::cluster::security::validate_cluster_peer_addr(&control_addr, allow_loopback)?;
        crate::cluster::security::validate_cluster_peer_addr(&media_addr, allow_loopback)?;

        use openraft::error::{ClientWriteError, RaftError};
        let in_membership = {
            let metrics = self.raft.metrics();
            let m = metrics.borrow_watched();
            m.membership_config
                .membership()
                .nodes()
                .any(|(id, _)| *id == node_id)
        };
        if in_membership {
            // A reseeded/replaced node can rejoin under its previous node ID
            // with a fresh, empty database — often at a new address.
            // `add_learner` is a silent no-op success for an existing member
            // id, so decide from current membership instead: refuse while the
            // existing member is still active, and only SetNodes once it has
            // been fenced (DOWN/LEAVING) so a duplicate ID cannot redirect
            // replication away from a live voter.
            if self.active_member_blocks_rejoin(node_id) {
                return Err(format!(
                    "node {node_id} is already an active cluster member; \
                     refuse address replacement until the existing member is DOWN or LEAVING"
                ));
            }
            crate::log_warn!(
                "Cluster: node {node_id} rejoined with an existing ID at {control_addr}; \
                 updating registered address for catch-up (likely a reseeded replacement)"
            );
            match self
                .raft
                .change_membership(
                    ChangeMembers::SetNodes(std::collections::BTreeMap::from([(
                        node_id,
                        BasicNode {
                            addr: control_addr.clone(),
                        },
                    )])),
                    false,
                )
                .await
            {
                Ok(_) => {}
                // A follower cannot write membership locally; forward the
                // rejoin so the leader fences it with its own health view.
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(ftl))) => {
                    return self
                        .forward_join_to_leader(ftl, node_id, control_addr, media_addr, proof)
                        .await;
                }
                Err(e) => return Err(format!("SetNodes for rejoined node {node_id}: {e}")),
            }
        } else {
            // `blocking: true` waits for the new learner to become line-rate
            // before returning, and the join response is what lets the joiner's
            // `ClusterManager::start` return and bind HTTP/RTMP. Returning as
            // soon as the membership change commits (openraft's `false`) would
            // let the joiner serve plays off an unreplicated stream/auth state
            // — and forever, when its advertised address is unreachable. The
            // openraft wait is itself unbounded (`wait(None)`), which would park
            // this control-connection task forever in exactly that case, so the
            // whole call is bounded: past the budget the join is reported as
            // failed and the joiner never starts.
            let added = tokio::time::timeout(
                JOIN_CATCHUP_TIMEOUT,
                self.raft.add_learner(
                    node_id,
                    BasicNode {
                        addr: control_addr.clone(),
                    },
                    true,
                ),
            )
            .await;
            match added {
                Ok(Ok(_)) => {}
                Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(ftl)))) => {
                    return self
                        .forward_join_to_leader(ftl, node_id, control_addr, media_addr, proof)
                        .await;
                }
                Ok(Err(e)) => return Err(format!("add_learner: {e}")),
                Err(_) => {
                    // Dropping the future above does not undo what blocking
                    // `add_learner` already committed: the membership change
                    // lands first, and only the catch-up wait is left hanging.
                    // So the id stays registered as a learner while
                    // `record_joined_peer_addresses`/`note_peer` below never
                    // run, and the retry takes the rejoin branch -- where
                    // `active_member_blocks_rejoin` cannot find the peer in
                    // `peers_snapshot()` and takes its "in membership but never
                    // heard from" arm, refusing the join until an operator
                    // removes the id. `sweep_stale` never fences it either: it
                    // only walks peers that are already tracked. Unlink the
                    // half-added learner so the joiner can retry cleanly.
                    // Best-effort like the unlink in `remove_peer` -- a
                    // rollback that cannot commit is logged, and the join is
                    // reported failed either way.
                    if let Err(e) = self
                        .change_membership_forwarded(ChangeMembers::RemoveNodes(
                            std::collections::BTreeSet::from([node_id]),
                        ))
                        .await
                    {
                        crate::log_warn!(
                            "Cluster: node {node_id} did not catch up within {JOIN_CATCHUP_TIMEOUT:?} \
                             and unlinking it from the membership node map failed ({e}); it stays \
                             registered as a learner and every retry is refused until an operator \
                             removes it"
                        );
                    }
                    return Err(format!(
                        "add_learner: node {node_id} did not catch up within {JOIN_CATCHUP_TIMEOUT:?}"
                    ));
                }
            }
        }

        if in_membership {
            // The previous incarnation had to be fenced DOWN/LEAVING for the
            // rejoin above to be accepted, so any `stream_owners` rows still
            // attributed to this id are unreachable: the replacement usually
            // arrives with a reseeded, empty database and cannot release them
            // itself. Queue the release in the retried cleanup set *before*
            // `note_peer(Learner)` below clears `down_since` — the leader's
            // DOWN-grace release only reads `down_since`, so a rejoin landing
            // inside that grace would otherwise cancel the queued release and
            // strand ghost owners for a publisher-less incarnation. The queued
            // cleanup is retried on every health tick independently of peer
            // health and does not depend on this node staying leader.
            //
            // Release synchronously *before* `note_peer(Learner)` clears
            // `down_since`: a queued release could otherwise run after the new
            // incarnation re-acquired a stream and delete its live row.
            let released =
                tokio::task::block_in_place(|| self.release_owners_for_node_with_fence(node_id));
            match released {
                Ok(_) => {
                    self.pending_node_cleanups
                        .lock()
                        .retain(|(queued, _)| *queued != node_id);
                }
                Err(NodeReleaseError { fence, error }) => {
                    crate::log_warn!(
                        "Cluster: releasing owners for rejoining node {node_id} failed \
                         ({error:?}); queuing fenced cleanup (epoch <= {fence}) for the next \
                         health tick"
                    );
                    self.pending_node_cleanups.lock().insert((node_id, fence));
                }
            }
        }

        self.record_joined_peer_addresses(node_id, &control_addr, &media_addr);
        let _ = self.media.connect_peer(node_id, &media_addr).await;
        self.health.note_peer(
            node_id,
            NodeHealthState::Learner,
            0.0,
            Some(control_addr.clone()),
            Some(media_addr.clone()),
        );
        let peers: Vec<JoinPeerInfo> = self
            .meta
            .all()
            .into_iter()
            .map(|(id, ctrl, media)| JoinPeerInfo {
                node_id: id,
                control_addr: ctrl,
                media_addr: media,
            })
            .collect();
        crate::log_info!("Cluster: node {node_id} joined as learner");
        // The joiner may never learn the outcome (a lost JoinResponse), so
        // the proof stays spendable until the new member is seen alive.
        self.defer_join_proof_burn(node_id, proof);
        Ok((self.cluster_id(), peers))
    }

    fn handle_admin_control(&self, msg: network::ControlMessage) -> network::ControlMessage {
        match msg {
            network::ControlMessage::AdminDrain { node_id, .. }
                if node_id == self.config.node_id =>
            {
                self.admission.force_drain();
                network::ControlMessage::AdminOk
            }
            network::ControlMessage::AdminResume { node_id, .. }
                if node_id == self.config.node_id =>
            {
                self.admission.force_resume();
                network::ControlMessage::AdminOk
            }
            network::ControlMessage::AdminRemove { node_id } => {
                let _ = node_id;
                network::ControlMessage::AdminErr {
                    message: "use DELETE /api/v1/cluster/nodes/{id} on a voter".into(),
                }
            }
            // Network DrainStream/RevokeViewer are best-effort hints after Raft
            // already applied the durable mutation. Ignore spoofed messages for
            // streams/viewers that are still fully live in the local DB — Raft
            // StateEffect still marks draining/revoked on apply.
            network::ControlMessage::DrainStream { stream_id } => {
                if self.stream_allows_network_drain(&stream_id) {
                    self.mark_stream_draining(&stream_id);
                    network::ControlMessage::AdminOk
                } else {
                    network::ControlMessage::AdminErr {
                        message: "drain rejected: stream not pending delete".into(),
                    }
                }
            }
            network::ControlMessage::RevokeViewer { viewer_id } => {
                if self.viewer_allows_network_revoke(&viewer_id) {
                    self.mark_viewer_revoked(&viewer_id);
                    network::ControlMessage::AdminOk
                } else {
                    network::ControlMessage::AdminErr {
                        message: "revoke rejected: viewer still present".into(),
                    }
                }
            }
            network::ControlMessage::SessionCountReq { stream_id } => {
                let count = self.local_live_sessions(&stream_id);
                network::ControlMessage::SessionCountResp { count }
            }
            network::ControlMessage::TopologyReq => {
                let peers: Vec<JoinPeerInfo> = self
                    .meta
                    .all()
                    .into_iter()
                    .map(|(id, ctrl, media)| JoinPeerInfo {
                        node_id: id,
                        control_addr: ctrl,
                        media_addr: media,
                    })
                    .collect();
                network::ControlMessage::TopologyResp {
                    ok: true,
                    message: "ok".into(),
                    cluster_id: self.cluster_id(),
                    peers,
                }
            }
            _ => network::ControlMessage::AdminErr {
                message: "unsupported admin".into(),
            },
        }
    }

    pub fn local_stream_stats_json(&self, stream_id: &str) -> serde_json::Value {
        let pubs = self.db.publisher_list(Some(stream_id));
        let players = self.db.player_list(Some(stream_id));
        serde_json::json!({
            "stream_id": stream_id,
            "owner_node_id": self.config.node_id,
            "publishers": pubs.len(),
            "players": players.len(),
            "publisher_rows": pubs,
            "player_rows": players,
        })
    }

    pub fn register_session_hooks(&self, hooks: SessionHooks) {
        if let Some(token) = self.pending_api_token.lock().take() {
            *hooks.api_token.write() = token;
        }
        *self.session_hooks.lock() = Some(hooks);
        // A restarted node queued its stale ownership rows during `start` (a
        // follower cannot forward the release before the admin proof token
        // exists). Retry now, while the RTMP shards have not started
        // accepting publishers yet; epoch fencing keeps the retry safe even
        // if it has to fall back to the health tick.
        self.retry_pending_stream_cleanups();
    }

    fn mark_stream_draining(&self, stream_id: &str) {
        if let Some(hooks) = self.session_hooks.lock().as_ref() {
            hooks.deleted_streams.lock().insert(stream_id.to_string());
        }
    }

    /// True when a peer `DrainStream` hint is backed by local durable state
    /// (Raft already applied begin-delete / the row is gone).
    fn stream_allows_network_drain(&self, stream_id: &str) -> bool {
        match self.db.stream_get(stream_id) {
            crate::db::DbLookup::Missing => true,
            crate::db::DbLookup::Failed => false,
            crate::db::DbLookup::Ok(_) => self.db.stream_pending_delete(stream_id) == Some(true),
        }
    }

    /// True when a peer `RevokeViewer` hint targets a viewer that is no longer
    /// in the local DB (Raft DeleteViewer already applied).
    fn viewer_allows_network_revoke(&self, viewer_id: &str) -> bool {
        !self.db.viewer_exists(viewer_id)
    }

    /// Clone hooks out of the mutex before invoking callbacks that may need
    /// to re-enter `session_hooks` (e.g. `mark_stream_draining`).
    fn force_unpublish_and_drain(&self, stream_id: &str) {
        let hooks = self.session_hooks.lock().clone();
        let Some(hooks) = hooks else {
            return;
        };
        (hooks.force_unpublish_stream)(stream_id);
        hooks.deleted_streams.lock().insert(stream_id.to_string());
    }

    /// True when `node_id` is still an active Raft member that should not be
    /// silently address-replaced by a rejoining process with the same ID.
    fn active_member_blocks_rejoin(&self, node_id: NodeId) -> bool {
        let in_membership = self.peer_in_membership(node_id);
        if !in_membership {
            return false;
        }
        let peers = self.health.peers_snapshot();
        match peers.into_iter().find(|(id, _)| *id == node_id) {
            Some((_, h)) => !matches!(h.state, NodeHealthState::Down | NodeHealthState::Leaving),
            // In membership but never heartbeated locally — treat as active
            // until fenced DOWN by sweep, so a live peer cannot be redirected.
            None => true,
        }
    }

    fn mark_stream_drain_clear(&self, stream_id: &str) {
        if self.local_live_sessions(stream_id) > 0 {
            // This node can apply DrainStream and ClearDrainStream back to
            // back while catching up (e.g. it was unreachable when the
            // leader counted remote sessions as zero and finalized the
            // delete), before the RTMP poll loop has had a chance to react
            // to the marker. Keep it set — and thus keep kicking local
            // sessions — until they actually drain.
            self.pending_drain_clears
                .lock()
                .insert(stream_id.to_string());
            return;
        }
        if let Some(hooks) = self.session_hooks.lock().as_ref() {
            hooks.deleted_streams.lock().remove(stream_id);
        }
    }

    /// Retry streams whose drain marker was kept because this node still had
    /// live local sessions when `ClearDrainStream` was applied. Called on
    /// every health-loop tick so the marker still gets cleared promptly once
    /// those sessions actually disconnect.
    fn retry_pending_drain_clears(&self) {
        let candidates: Vec<String> = self.pending_drain_clears.lock().iter().cloned().collect();
        for stream_id in candidates {
            if self.local_live_sessions(&stream_id) == 0 {
                self.pending_drain_clears.lock().remove(&stream_id);
                if let Some(hooks) = self.session_hooks.lock().as_ref() {
                    hooks.deleted_streams.lock().remove(&stream_id);
                }
                // Sessions are gone, so no further frame can recreate the
                // remapper: complete the deferred timeline reset.
                self.media
                    .reset_timelines_for(std::slice::from_ref(&stream_id));
            }
        }
    }

    /// Queue an acquire whose write failed before Raft answered for
    /// reconciliation on the next health tick.
    ///
    /// The record is kept until the write's fate is known: giving up on the
    /// client side does not cancel the leader's write, so a write that lands
    /// later still has to be reconciled and released. Dropping an unresolved
    /// record would leave exactly the ghost owner the reconciliation exists to
    /// prevent, so the list holds the writes whose outcome is still open and
    /// shrinks again as soon as the cluster makes progress.
    fn queue_ambiguous_acquire(&self, stream_id: String, node_id: u64, acquired_at: i64) {
        let mut pending = self.pending_ambiguous_acquires.lock();
        if pending
            .iter()
            .any(|(s, n, a, _)| *s == stream_id && *n == node_id && *a == acquired_at)
        {
            // Already queued for this exact write.
            return;
        }
        pending.push((stream_id, node_id, acquired_at, Instant::now()));
        if pending.len() > MAX_PENDING_AMBIGUOUS_ACQUIRES {
            crate::log_warn!(
                "Cluster: {} ambiguous acquires are still unresolved; they are kept \
                 until their write either lands or is superseded",
                pending.len()
            );
        }
    }

    /// Keep an ambiguous-acquire record for the next tick, unless it has aged
    /// out. A write whose outcome is still unknown after
    /// `AMBIGUOUS_ACQUIRE_MAX_AGE` does not land any more, so the record is
    /// dropped with a warning instead of being retried forever.
    fn requeue_ambiguous_acquire(&self, record: (String, u64, i64, Instant)) {
        let (stream_id, node_id, acquired_at, queued_at) = record;
        if queued_at.elapsed() >= AMBIGUOUS_ACQUIRE_MAX_AGE {
            crate::log_warn!(
                "Cluster: dropping the unresolved acquire for stream {stream_id} (node {node_id}); \
                 it has been open for longer than {AMBIGUOUS_ACQUIRE_MAX_AGE:?}"
            );
            return;
        }
        self.pending_ambiguous_acquires
            .lock()
            .push((stream_id, node_id, acquired_at, queued_at));
    }

    /// Check each acquire whose write failed before Raft answered for whether
    /// the write actually landed after all; if it did, release it — the
    /// caller already gave up and no local publisher is using that
    /// reservation.
    fn reconcile_ambiguous_acquires(&self) {
        let pending: Vec<(String, u64, i64, Instant)> =
            self.pending_ambiguous_acquires.lock().drain(..).collect();
        for (stream_id, node_id, acquired_at, queued_at) in pending {
            let Some(owner) = self.db.stream_owner_get(&stream_id) else {
                // The write may still commit on a later tick — keep the
                // record until the row appears (and is released) or a different
                // acquire supersedes it. The client-side give-up does not
                // cancel the leader's write, so a record whose write is still
                // open must not be dropped.
                self.requeue_ambiguous_acquire((stream_id, node_id, acquired_at, queued_at));
                continue;
            };
            if owner.owner_node_id != node_id || owner.acquired_at != acquired_at {
                // Either it never committed, or a different (later, genuine)
                // acquire has since taken the route — leave it alone.
                continue;
            }
            let local_publishers = match self.db.publisher_list_checked(Some(&stream_id)) {
                crate::db::DbLookup::Ok(list) => list,
                crate::db::DbLookup::Missing => Vec::new(),
                crate::db::DbLookup::Failed => {
                    // Do not read a failed lookup as "no publisher": releasing
                    // now could drop ownership out from under a live
                    // publisher. Keep the record and retry next tick.
                    self.requeue_ambiguous_acquire((stream_id, node_id, acquired_at, queued_at));
                    continue;
                }
            };
            if local_publishers.iter().any(|p| p.active) {
                // A local publisher still holds the stream: either it is
                // publishing under a genuine same-second acquire — its own
                // epoch-matched release frees the row, so the retry below
                // becomes a no-op — or it is a restored old publisher whose
                // row is a ghost for the committed newer epoch. Keep the
                // record so the release is retried once the publisher
                // disconnects, instead of dropping it (which would leave a
                // ghost owner no node reconciles).
                self.requeue_ambiguous_acquire((stream_id, node_id, acquired_at, queued_at));
                continue;
            }
            crate::log_warn!(
                "Cluster: acquire for stream {stream_id} failed client-side but later \
                 committed at epoch={}; releasing the unclaimed reservation",
                owner.epoch
            );
            if let Err(e) = self.release_stream_owner(&stream_id, owner.epoch) {
                crate::log_warn!(
                    "Cluster: failed to release ambiguously-committed acquire for {stream_id}: {e:?}"
                );
                // Still ambiguous — retry on the next tick.
                self.requeue_ambiguous_acquire((stream_id, node_id, acquired_at, queued_at));
            }
        }
    }

    /// After returning to READY from an isolation/partition, this node's
    /// local active publishers may still hold `stream_owners` rows and keep
    /// exporting under an epoch a majority already released (and possibly
    /// reassigned) while this node was cut off. Reacquire ownership for each
    /// such stream so exports resume under a fresh, correctly fenced epoch.
    /// A conflict (a replacement owner already claimed it) forces the local
    /// publisher off via `session_hooks.force_unpublish_stream` when hooks are
    /// registered (normal RTMP runtime); otherwise the conflict is only logged.
    fn reconcile_publishers_after_isolation(&self) {
        let node_id = self.config.node_id;
        let mut retry = false;
        // Streams with an unresolved acquire are settled by
        // `reconcile_ambiguous_acquires`; issuing another acquire for them
        // could race the write that is already in flight.
        let ambiguous: std::collections::HashSet<String> = self
            .pending_ambiguous_acquires
            .lock()
            .iter()
            .map(|(stream_id, _, _, _)| stream_id.clone())
            .collect();
        for p in self.db.publisher_list_all() {
            if ambiguous.contains(&p.stream_id) {
                retry = true;
                continue;
            }
            let owner = self.db.stream_owner_get(&p.stream_id);
            if owner.as_ref().map(|o| o.owner_node_id) == Some(node_id) {
                continue;
            }
            // A fresh epoch is essential: reusing 0 (or the old one) makes the
            // stored row disagree with the epoch the live publisher stamps on
            // exported frames, so every receiver fences its media.
            let epoch = self.ownership.next_epoch();
            match self.acquire_stream_owner(&p.stream_id, node_id, epoch, crate::db::now_ts()) {
                Ok(epoch) => {
                    let retag = self
                        .session_hooks
                        .lock()
                        .as_ref()
                        .map(|hooks| Arc::clone(&hooks.retag_stream_epoch));
                    if retag.is_some_and(|retag| !retag(&p.stream_id, epoch)) {
                        // The publisher closed between the listing and the
                        // acquire: its close released the old epoch, so
                        // nothing would release this one and the stream
                        // would stay blocked for publishers on other nodes.
                        if let Err(e) = self.release_stream_owner(&p.stream_id, epoch) {
                            retry = true;
                            crate::log_warn!(
                                "Cluster: could not release stream {} after its publisher closed \
                                 during recovery ({e:?}); retrying on the next tick",
                                p.stream_id
                            );
                        }
                        continue;
                    }
                    crate::log_info!(
                        "Cluster: reacquired ownership of stream {} at epoch {epoch} after isolation cleared",
                        p.stream_id
                    );
                }
                Err(crate::state::CoordError::Conflict) => {
                    crate::log_warn!(
                        "Cluster: stream {} was claimed by another owner after isolation cleared; \
                         forcing local publisher off",
                        p.stream_id
                    );
                    self.force_unpublish_and_drain(&p.stream_id);
                }
                Err(e) => {
                    // A local admission refusal or an in-flight write failure is
                    // not proof that another node owns the stream. Leave the
                    // local publisher running and retry on the next tick.
                    retry = true;
                    crate::log_warn!(
                        "Cluster: could not reacquire ownership of stream {} after isolation cleared \
                         ({e:?}); deferring to the next tick",
                        p.stream_id
                    );
                }
            }
        }
        self.recovery_retry_pending.store(retry, Ordering::Release);
    }

    fn mark_viewer_revoked(&self, viewer_id: &str) {
        if let Some(hooks) = self.session_hooks.lock().as_ref() {
            hooks
                .revoked_viewers
                .lock()
                .insert(viewer_id.to_string(), std::time::Instant::now());
        }
    }

    fn apply_api_token(&self, token: &str) {
        if let Some(hooks) = self.session_hooks.lock().as_ref() {
            *hooks.api_token.write() = token.to_string();
            self.pending_api_token.lock().take();
        } else {
            *self.pending_api_token.lock() = Some(token.to_string());
        }
    }

    fn local_live_sessions(&self, stream_id: &str) -> u64 {
        if let Some(hooks) = self.session_hooks.lock().as_ref() {
            return (hooks.local_stream_sessions)(stream_id);
        }
        0
    }

    pub fn poll_side_effects(&self) {
        self.process_state_effects();
    }

    fn process_state_effects(&self) {
        let guard = self.effects_rx.lock();
        let Some(rx) = guard.as_ref() else {
            return;
        };
        use crate::cluster::raft::state_machine::StateEffect;
        while let Ok(effect) = rx.try_recv() {
            match effect {
                StateEffect::DrainStream(id) => self.mark_stream_draining(&id),
                StateEffect::ClearDrainStream(id) => {
                    self.mark_stream_drain_clear(&id);
                    // `ClearDrainStream` is emitted only when a finalize
                    // actually removed the stream row, and a stream deleted
                    // after its publisher already released ownership emits no
                    // later `OwnershipChanged`, so drop its timeline remapper
                    // here instead of waiting for the next
                    // `sync_ownership_from_db` prune to be triggered.
                    //
                    // Only once no local session can still emit frames for the
                    // stream: otherwise a frame processed after this point
                    // would recreate the remapper, and the prune would reset it
                    // again on every tick while sessions remain. The deferred
                    // reset happens in `retry_pending_drain_clears`.
                    if self.local_live_sessions(&id) == 0 {
                        self.media.reset_timelines_for(std::slice::from_ref(&id));
                    }
                }
                StateEffect::RevokeViewer(id) => self.mark_viewer_revoked(&id),
                StateEffect::ApiToken(token) => self.apply_api_token(&token),
                StateEffect::OwnershipChanged => self.sync_ownership_from_db(),
            }
        }
    }

    fn restore_topology_from_membership(&self, sm: &SqliteStateMachine) {
        let membership = sm.last_membership();
        for (id, node) in membership.membership().nodes() {
            if *id == self.config.node_id {
                continue;
            }
            let ctrl = node.addr.clone();
            self.network.upsert_node(*id, ctrl.clone());
            // Media addr unknown until topology/heartbeat; seed control only.
            let media = self.meta.get(*id).map(|(_, m)| m).unwrap_or_default();
            self.meta.set_addrs(*id, ctrl.clone(), media);
            self.health
                .note_peer(*id, NodeHealthState::Ready, 0.0, Some(ctrl), None);
        }
    }

    /// Drop meta/health/media/network cache entries for nodes no longer in
    /// Raft membership. Runs on every node so removals are not initiator-only.
    fn prune_topology_to_membership(&self) {
        let Some(rm) = self.last_metrics.lock().clone() else {
            return;
        };
        // Promoting a learner to voter changes Raft membership but the
        // node's own local health stays `Learner` (set once at join) unless
        // reconciled here; otherwise it keeps advertising/reporting itself
        // as a learner indefinitely after a successful promotion.
        if self.health.local() == NodeHealthState::Learner
            && rm
                .membership_config
                .membership()
                .voter_ids()
                .any(|id| id == self.config.node_id)
        {
            self.health.set_local(NodeHealthState::Ready);
            crate::log_info!(
                "Cluster: node {} promoted to voter, health Learner -> Ready",
                self.config.node_id
            );
        }
        let members: std::collections::HashSet<NodeId> = rm
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .collect();
        if members.is_empty() {
            return;
        }
        let now = Instant::now();
        self.joins_awaiting_membership
            .lock()
            .retain(|id, recorded| {
                !members.contains(id)
                    && now.saturating_duration_since(*recorded) < JOIN_MEMBERSHIP_HOLD
            });
        // If Raft membership no longer includes this node (another member
        // removed us), stop admitting and tear down local publishers — do not
        // keep serving after ownership can be reassigned elsewhere.
        if !members.contains(&self.config.node_id)
            && self.health.local() != NodeHealthState::Leaving
        {
            crate::log_warn!(
                "Cluster: this node {} is no longer in Raft membership; entering Leaving",
                self.config.node_id
            );
            self.health.set_local(NodeHealthState::Leaving);
            self.admission.force_drain();
            for p in self.db.publisher_list_all() {
                self.force_unpublish_and_drain(&p.stream_id);
            }
        }
        for (id, _, _) in self.meta.all() {
            if id == self.config.node_id || members.contains(&id) {
                continue;
            }
            // Accepted on the leader, not in this node's membership view yet.
            if self.joins_awaiting_membership.lock().contains_key(&id) {
                continue;
            }
            self.meta.remove(id);
            self.health.remove(id);
            self.media.disconnect_peer(id);
            self.network.nodes.write().remove(&id);
            self.drop_peer_heartbeat_caches(id);
            crate::log_info!("Cluster: pruned removed node {id} from local topology caches");
        }
    }

    /// Take over the addresses of all members `peer_addr` knows.
    async fn refresh_topology_from(&self, peer_addr: &str) -> Result<(), String> {
        self.apply_topology_from(peer_addr, |_| true).await
    }

    /// Take over the addresses of the members `peer_addr` knows and `wanted`
    /// accepts.
    async fn apply_topology_from(
        &self,
        peer_addr: &str,
        wanted: impl Fn(NodeId) -> bool,
    ) -> Result<(), String> {
        let (cluster_id, peers) = network::send_topology(
            peer_addr,
            &self.config.secret,
            self.config.node_id,
            self.tls_client.clone(),
        )
        .await?;
        let local = self.db.setting_get(CLUSTER_ID_SETTING);
        verify_cluster_identity(local.as_deref(), &cluster_id)?;
        if !cluster_id.is_empty() && local.is_none() {
            let _ = self.db.setting_set(CLUSTER_ID_SETTING, &cluster_id);
        }
        let allow_loopback = self.config.allow_loopback_peer_addrs;
        for p in peers {
            if p.node_id == self.config.node_id || !wanted(p.node_id) {
                continue;
            }
            if let Err(reason) = crate::cluster::security::validate_cluster_peer_addr(
                &p.control_addr,
                allow_loopback,
            ) {
                crate::log_warn!(
                    "Cluster: ignoring topology peer {} with rejected control address: {}",
                    p.node_id,
                    reason
                );
                continue;
            }
            let media_addr = if p.media_addr.is_empty() {
                self.meta.get(p.node_id).map(|(_, m)| m).unwrap_or_default()
            } else {
                p.media_addr.clone()
            };
            if !media_addr.is_empty()
                && let Err(reason) = crate::cluster::security::validate_cluster_peer_addr(
                    &media_addr,
                    allow_loopback,
                )
            {
                crate::log_warn!(
                    "Cluster: ignoring topology peer {} with rejected media address: {}",
                    p.node_id,
                    reason
                );
                continue;
            }
            self.network.upsert_node(p.node_id, p.control_addr.clone());
            self.meta
                .set_addrs(p.node_id, p.control_addr.clone(), media_addr.clone());
            if !media_addr.is_empty() {
                let _ = self.media.connect_peer(p.node_id, &media_addr).await;
                self.health.note_peer(
                    p.node_id,
                    NodeHealthState::Ready,
                    0.0,
                    Some(p.control_addr),
                    Some(media_addr),
                );
            }
        }
        Ok(())
    }

    /// Like `refresh_topology_from`, but if the given address doesn't answer,
    /// fall back to any peer control address already restored from persisted
    /// Raft membership (`restore_topology_from_membership` runs before this
    /// is called). A surviving majority of an existing cluster must be able
    /// to restart even if the original bootstrap/join address is
    /// permanently gone, as long as some other persisted member responds.
    async fn refresh_topology_from_any(&self, primary_addr: &str) -> Result<(), String> {
        let primary_err = match self.refresh_topology_from(primary_addr).await {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        let local_id = self.config.node_id;
        let fallbacks: Vec<String> = self
            .meta
            .all()
            .into_iter()
            .filter(|(id, _, _)| *id != local_id)
            .map(|(_, ctrl, _)| ctrl)
            .filter(|ctrl| ctrl != primary_addr)
            .collect();
        for ctrl in fallbacks {
            if self.refresh_topology_from(&ctrl).await.is_ok() {
                return Ok(());
            }
        }
        Err(primary_err)
    }

    /// Members of the Raft configuration whose control or media address this
    /// node does not know.
    fn members_without_addrs(&self) -> Vec<NodeId> {
        let Some(metrics) = self.last_metrics.lock().clone() else {
            return Vec::new();
        };
        metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .filter(|id| *id != self.config.node_id)
            .filter(|id| {
                self.meta
                    .get(*id)
                    .is_none_or(|(control, media)| control.is_empty() || media.is_empty())
            })
            .collect()
    }

    /// Learn the addresses of members that joined through another node.
    ///
    /// Only the node a member joins through (and the leader) hears its
    /// addresses. Raft replicates the membership but no media address, and on
    /// a plaintext cluster a heartbeat does not register one. Without this, a
    /// node sends no heartbeats to members that joined after it and cannot
    /// subscribe to their streams. Only the missing members are taken over, so
    /// that a repeated lookup never refreshes the liveness of a known peer.
    async fn learn_missing_members(&self) {
        let peers: Vec<String> = self
            .meta
            .all()
            .into_iter()
            .filter(|(id, control, _)| *id != self.config.node_id && !control.is_empty())
            .map(|(_, control, _)| control)
            .collect();
        for peer in peers {
            let missing = self.members_without_addrs();
            if missing.is_empty() {
                return;
            }
            if self
                .apply_topology_from(&peer, |id| missing.contains(&id))
                .await
                .is_err()
            {
                continue;
            }
            let still_missing = self.members_without_addrs();
            let learned: Vec<NodeId> = missing
                .into_iter()
                .filter(|id| !still_missing.contains(id))
                .collect();
            if learned.is_empty() {
                continue;
            }
            crate::log_info!("Cluster: learned the addresses of nodes {learned:?}");
            // Viewers that asked for a stream of these nodes before.
            let streams: Vec<String> = self
                .db
                .stream_owner_list()
                .into_iter()
                .filter(|owner| learned.contains(&owner.owner_node_id))
                .map(|owner| owner.stream_id)
                .collect();
            self.refresh_subscriptions_for(&streams);
        }
    }

    /// True while any non-self member still has no known media address.
    fn missing_member_media_addrs(&self) -> bool {
        self.meta
            .all()
            .iter()
            .any(|(id, _, media)| *id != self.config.node_id && media.is_empty())
    }

    /// Re-query every known peer control address until every member's media
    /// address is known or a bounded deadline expires. A single successful
    /// refresh can still return an incomplete topology — a freshly restarted
    /// responder may not know every member's media address yet — so retrying
    /// instead of stopping at the first response is required for recovery.
    async fn recover_missing_media_addrs(&self) {
        let ctrls: Vec<String> = self
            .meta
            .all()
            .into_iter()
            .filter(|(id, ctrl, _)| *id != self.config.node_id && !ctrl.is_empty())
            .map(|(_, ctrl, _)| ctrl)
            .collect();
        if ctrls.is_empty() || !self.missing_member_media_addrs() {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(TOPOLOGY_RECOVERY_TIMEOUT_SECS);
        loop {
            let mut responded = false;
            for ctrl in &ctrls {
                if self.refresh_topology_from(ctrl).await.is_ok() {
                    responded = true;
                    if !self.missing_member_media_addrs() {
                        return;
                    }
                }
            }
            if !self.missing_member_media_addrs() {
                return;
            }
            if Instant::now() >= deadline {
                crate::log_warn!(
                    "Cluster: peer media addresses still unknown after {TOPOLOGY_RECOVERY_TIMEOUT_SECS}s; media routing may stay degraded until peers recover"
                );
                return;
            }
            if !responded {
                crate::log_warn!(
                    "Cluster: topology refresh after restart failed for all peers; retrying"
                );
            }
            tokio::time::sleep(Duration::from_millis(TOPOLOGY_RECOVERY_RETRY_MS)).await;
        }
    }

    /// Test-only entry point for the restart media-address recovery path.
    #[cfg(feature = "test-support")]
    pub async fn recover_missing_media_addrs_for_test(&self) {
        self.recover_missing_media_addrs().await;
    }

    /// Node ids whose heartbeat-derived counts may be summed. A node that was
    /// removed from the cluster is dropped from the health tracker as well as
    /// from its caches; filtering here is belt-and-braces so a leftover cache
    /// entry can never keep counting against session/viewer limits.
    fn cached_count_peer_ids(&self) -> std::collections::HashSet<NodeId> {
        self.health
            .peers_snapshot()
            .into_iter()
            .map(|(id, _)| id)
            .filter(|id| *id != self.config.node_id)
            .collect()
    }

    /// Sum active play sessions for `viewer_id` across peers (excludes local).
    pub fn remote_viewer_session_count_cached(&self, viewer_id: &str) -> u64 {
        let peers = self.cached_count_peer_ids();
        let counts = self.peer_viewer_players.lock();
        counts
            .iter()
            .filter(|(id, _)| peers.contains(*id))
            .map(|(_, m)| m.get(viewer_id).copied().unwrap_or(0))
            .sum()
    }

    /// Sum live RTMP sessions for `stream_id` across peers (excludes local).
    /// Uses heartbeat-cached per-stream player counts to avoid control-plane RPC storms.
    pub fn remote_stream_session_count_cached(&self, stream_id: &str) -> u64 {
        let peers = self.cached_count_peer_ids();
        let counts = self.peer_stream_players.lock();
        counts
            .iter()
            .filter(|(id, _)| peers.contains(*id))
            .map(|(_, m)| m.get(stream_id).copied().unwrap_or(0))
            .sum()
    }

    /// Authorize an inbound media `Subscribe` on a stream this node owns.
    /// Peers must either be configured standby replicas or report active local
    /// players for the stream via `SessionCountReq`.
    pub async fn authorize_inbound_media_subscribe(
        &self,
        peer_id: NodeId,
        app: &str,
        stream_id: &str,
    ) -> bool {
        self.inbound_media_subscribe_verdict(peer_id, app, stream_id)
            .await
            == InboundSubscribeVerdict::Allow
    }

    /// Like [`Self::authorize_inbound_media_subscribe`], but reports a
    /// transient control-plane/topology failure separately from an
    /// authorization verdict so the media plane can retry it instead of
    /// treating it as a permanent denial.
    pub async fn inbound_media_subscribe_verdict(
        &self,
        peer_id: NodeId,
        _app: &str,
        stream_id: &str,
    ) -> InboundSubscribeVerdict {
        if peer_id == self.config.node_id {
            return InboundSubscribeVerdict::Deny;
        }
        if !self.peer_in_membership(peer_id) {
            return InboundSubscribeVerdict::Deny;
        }
        let Some(owner) = self.db.stream_owner_get(stream_id) else {
            return InboundSubscribeVerdict::Deny;
        };
        if owner.owner_node_id != self.config.node_id {
            return InboundSubscribeVerdict::Deny;
        }
        if self
            .standby_candidates(Some(self.config.node_id), &[])
            .contains(&peer_id)
        {
            return InboundSubscribeVerdict::Allow;
        }
        // No control address yet is a topology/timing condition, not proof
        // that the peer may not subscribe.
        let Some((ctrl, _)) = self.meta.get(peer_id) else {
            return InboundSubscribeVerdict::Transient;
        };
        match network::send_session_count(
            &ctrl,
            &self.config.secret,
            self.config.node_id,
            stream_id.to_string(),
            self.tls_client.clone(),
        )
        .await
        {
            Ok(count) if count > 0 => InboundSubscribeVerdict::Allow,
            Ok(_) => InboundSubscribeVerdict::Deny,
            Err(_) => InboundSubscribeVerdict::Transient,
        }
    }

    /// Sum live RTMP sessions for `stream_id` across peers (excludes local).
    ///
    /// Peers whose heartbeat report is stale are skipped entirely: their RPC
    /// cannot succeed and their cached count would never be refreshed, so
    /// counting either would let a dead peer pin a delete drain forever.
    pub async fn remote_stream_session_count(&self, stream_id: &str) -> u64 {
        let cached = self.peer_stream_players.lock().clone();
        let mut total = 0u64;
        let mut rpc_peers = 0u64;
        for (id, ctrl, _) in self.meta.all() {
            if id == self.config.node_id {
                continue;
            }
            if self.health.peer_report_stale(id) {
                continue;
            }
            rpc_peers += 1;
            match network::send_session_count(
                &ctrl,
                &self.config.secret,
                self.config.node_id,
                stream_id.to_string(),
                self.tls_client.clone(),
            )
            .await
            {
                Ok(n) => total = total.saturating_add(n),
                // Per-peer fallback: a reachable peer returning zero must not
                // discard the last heartbeat count for an unreachable peer.
                // Only used while the peer's report is fresh (checked above).
                Err(_) => {
                    let n = cached
                        .get(&id)
                        .and_then(|m| m.get(stream_id).copied())
                        .unwrap_or(0);
                    total = total.saturating_add(n);
                }
            }
        }
        if rpc_peers == 0 {
            return 0;
        }
        total
    }

    /// Best-effort broadcast of drain/revoke markers to peers (Raft apply also marks locally).
    pub async fn broadcast_drain_stream(&self, stream_id: &str) {
        self.mark_stream_draining(stream_id);
        for (id, ctrl, _) in self.meta.all() {
            if id == self.config.node_id {
                continue;
            }
            let _ = network::send_admin(
                &ctrl,
                &self.config.secret,
                self.config.node_id,
                network::ControlMessage::DrainStream {
                    stream_id: stream_id.to_string(),
                },
                self.tls_client.clone(),
            )
            .await;
        }
    }

    pub async fn broadcast_revoke_viewer(&self, viewer_id: &str) {
        self.mark_viewer_revoked(viewer_id);
        for (id, ctrl, _) in self.meta.all() {
            if id == self.config.node_id {
                continue;
            }
            let _ = network::send_admin(
                &ctrl,
                &self.config.secret,
                self.config.node_id,
                network::ControlMessage::RevokeViewer {
                    viewer_id: viewer_id.to_string(),
                },
                self.tls_client.clone(),
            )
            .await;
        }
    }

    /// Proxy stats from the owning node when this node is not the owner.
    ///
    /// The returned read-budget guard keeps a large `StatsProxyResp` accounted
    /// for against the control-read budget until the caller drops it.
    pub async fn proxy_stream_stats(
        &self,
        stream_id: &str,
    ) -> Option<(
        serde_json::Value,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    )> {
        let owner = self.db.stream_owner_get(stream_id)?;
        if owner.owner_node_id == self.config.node_id {
            return Some((self.local_stream_stats_json(stream_id), None));
        }
        let addr = self.meta.get(owner.owner_node_id).map(|(c, _)| c)?;
        network::send_stats_proxy(
            &addr,
            &self.config.secret,
            self.config.node_id,
            stream_id.to_string(),
            self.tls_client.clone(),
        )
        .await
        .ok()
    }

    /// Notify media hub that a local player session needs frames from a remote
    /// owner. `session` is the player row id, so re-notifying the same session
    /// cannot leak a ref.
    pub fn notify_play_subscription(&self, session: &str, app: &str, stream_id: &str) {
        let Some(owner) = self.db.stream_owner_get(stream_id) else {
            return;
        };
        if owner.owner_node_id == self.config.node_id {
            return;
        }
        let Some((_, media_addr)) = self.meta.get(owner.owner_node_id) else {
            return;
        };
        let media = Arc::clone(&self.media);
        let app = app.to_string();
        let stream = stream_id.to_string();
        let session = session.to_string();
        let peer = owner.owner_node_id;
        let epoch = owner.epoch;
        self.rt_handle.spawn(async move {
            media
                .subscribe_remote(&media_addr, peer, &app, &stream, epoch, &session)
                .await;
        });
    }

    /// Drop the remote media ref held by one local player session.
    pub fn notify_play_unsubscribe(&self, session: &str, app: &str, stream_id: &str) {
        let Some(owner) = self.ownership.get(stream_id).or_else(|| {
            self.db
                .stream_owner_get(stream_id)
                .map(|o| (o.owner_node_id, o.epoch))
        }) else {
            return;
        };
        let (owner_node, _) = owner;
        if owner_node == self.config.node_id {
            return;
        }
        let media = Arc::clone(&self.media);
        let app = app.to_string();
        let stream = stream_id.to_string();
        let session = session.to_string();
        self.rt_handle.spawn(async move {
            media
                .unsubscribe_remote(&session, owner_node, &app, &stream)
                .await;
        });
    }

    /// Unsubscribe local players from previously-captured remote owners.
    ///
    /// Must run *after* the ownership tracker has been updated, using the
    /// `(node, epoch)` values captured *before* the swap — looking the owner
    /// up again would only see the new owner (see `sync_ownership_from_db`).
    fn unsubscribe_captured_remote_owners(&self, previous: &[(String, Option<(u64, u64)>)]) {
        for (stream_id, old_owner) in previous {
            let Some((old_node, _)) = old_owner else {
                continue;
            };
            if *old_node == self.config.node_id {
                continue;
            }
            // An epoch-only change keeps the same owner: the refs are still
            // valid because the owner keeps serving the stream, and dropping
            // them would lose the standby/viewer refs without a re-subscribe.
            if self.ownership.get(stream_id).map(|(node, _)| node) == Some(*old_node) {
                continue;
            }
            let app = match self.db.stream_get(stream_id) {
                crate::db::DbLookup::Ok(s) => s.app,
                _ => "live".to_string(),
            };
            let media = Arc::clone(&self.media);
            let owner_node = *old_node;
            let stream = stream_id.clone();
            self.rt_handle.spawn(async move {
                media
                    .unsubscribe_remote_all(owner_node, &app, &stream)
                    .await;
            });
        }
    }

    /// Re-subscribe local players after ownership epoch/node changes.
    fn refresh_subscriptions_for(&self, stream_ids: &[String]) {
        // Keep receive-side timeline remappers across owner changes so players
        // see a monotonic handoff (new owner often restarts timestamps at 0).
        for sid in stream_ids {
            let app = match self.db.stream_get(sid) {
                crate::db::DbLookup::Ok(s) => s.app,
                _ => "live".to_string(),
            };
            // One ref per active player session; re-adding an existing session
            // is idempotent, so no unsubscribe is needed here. The old owner's
            // refs were dropped by `unsubscribe_captured_remote_owners` when the
            // owner node actually changed.
            let sessions: Vec<String> = self
                .db
                .player_list(Some(sid))
                .iter()
                .filter(|p| p.active)
                .map(|p| p.id.clone())
                .collect();
            for session in &sessions {
                self.notify_play_subscription(session, &app, sid);
            }
        }
    }

    /// Re-check streams whose publisher lookup failed while ownership moved
    /// away. A successful read either kicks a still-active local publisher or
    /// clears the pending entry.
    fn retry_pending_publisher_checks(&self) {
        let pending: Vec<String> = self
            .pending_publisher_checks
            .lock()
            .iter()
            .cloned()
            .collect();
        for stream_id in pending {
            if self.ownership.get(&stream_id).map(|(n, _)| n) == Some(self.config.node_id) {
                self.pending_publisher_checks.lock().remove(&stream_id);
                continue;
            }
            match self.db.publisher_list_checked(Some(&stream_id)) {
                crate::db::DbLookup::Ok(publishers) => {
                    if publishers.iter().any(|p| p.active) {
                        self.force_unpublish_and_drain(&stream_id);
                    }
                    self.pending_publisher_checks.lock().remove(&stream_id);
                }
                crate::db::DbLookup::Missing => {
                    self.pending_publisher_checks.lock().remove(&stream_id);
                }
                // Keep retrying: the read failure still proves nothing.
                crate::db::DbLookup::Failed => {}
            }
        }
    }

    /// Reset the timeline state of streams that no longer exist. Streams that
    /// still have local sessions are deferred until those drain.
    fn prune_deleted_timelines(&self) {
        let timeline_ids = self.media.timeline_stream_ids();
        if timeline_ids.is_empty() {
            return;
        }
        // One query for every timeline id instead of a `stream_get` per
        // id per tick. A DB error skips pruning this tick (fail-safe)
        // rather than treating every stream as gone.
        let crate::db::DbLookup::Ok(existing) = self.db.stream_ids() else {
            return;
        };
        let mut gone: Vec<String> = Vec::new();
        for sid in timeline_ids {
            if existing.contains(&sid) {
                continue;
            }
            if self.local_live_sessions(&sid) == 0 {
                gone.push(sid);
            } else {
                // Local sessions can still emit frames for this
                // deleted stream; defer the reset (and the repeated
                // prune) until they drain.
                self.pending_drain_clears.lock().insert(sid);
            }
        }
        self.media.reset_timelines_for(&gone);
    }

    /// The applied owner of `stream_id` moved away (or was cleared): kick a
    /// local publisher so it does not keep serving under a stale epoch after
    /// isolation catch-up.
    fn kick_local_publisher_of_lost_stream(&self, stream_id: &str) {
        match self.db.publisher_list_checked(Some(stream_id)) {
            crate::db::DbLookup::Ok(publishers) => {
                if publishers.iter().any(|p| p.active) {
                    self.force_unpublish_and_drain(stream_id);
                }
            }
            // A failed read cannot prove there is no local publisher.
            // Remember the stream and re-check it on later ticks.
            crate::db::DbLookup::Failed => {
                self.pending_publisher_checks
                    .lock()
                    .insert(stream_id.to_string());
            }
            crate::db::DbLookup::Missing => {}
        }
    }

    /// Sync in-memory ownership from SQLite (followers apply Raft → DB).
    fn sync_ownership_from_db(&self) {
        self.retry_pending_publisher_checks();
        // A failed read is not "no owners": feeding an empty list into
        // sync_from() would fence every tracked stream and trigger a
        // destructive release/unsubscribe pass. Skip the tick instead.
        // The health tick can race a local acquire/release between the DB
        // read and the tracker lock; the generation guard rejects a snapshot
        // that predates such a local change instead of overwriting it.
        let generation = self.ownership.generation();
        // Read before the rows, so that they are at least this recent.
        let applied = self
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map_or(0, |id| id.index);
        let owners = match self.db.stream_owner_list_result() {
            Ok(owners) => owners,
            Err(e) => {
                crate::log_error!("Cluster: ownership sync skipped, owner read failed: {e}");
                return;
            }
        };
        let Some(changed) = self
            .ownership
            .sync_from_if_unchanged(&owners, generation, applied)
        else {
            crate::log_debug!(
                "Cluster: ownership snapshot changed while it was read; retrying next tick"
            );
            return;
        };
        // Reclaim timeline state for deleted streams even when the ownership
        // sync reports no change: a locally released stream has no tracker
        // entry to report, so its remapper would otherwise leak.
        self.prune_deleted_timelines();
        if changed.is_empty() {
            return;
        }
        // sync_from() already replaced the tracker with the new owners, so
        // looking them up now (as refresh_subscriptions_for's
        // notify_play_unsubscribe does) would only ever find the new owner,
        // never unsubscribing from the actual previous one. Unsubscribe
        // directly from the (node, epoch) sync_from captured before the
        // swap.
        for (stream_id, old_owner) in &changed {
            let still_ours =
                self.ownership.get(stream_id).map(|(n, _)| n) == Some(self.config.node_id);
            if !still_ours {
                self.kick_local_publisher_of_lost_stream(stream_id);
            }
            let Some((old_node, _)) = old_owner else {
                continue;
            };
            if *old_node == self.config.node_id {
                continue;
            }
            // Same owner, new epoch: refs stay valid and must not be dropped.
            if self.ownership.get(stream_id).map(|(n, _)| n) == Some(*old_node) {
                continue;
            }
            let app = match self.db.stream_get(stream_id) {
                crate::db::DbLookup::Ok(s) => s.app,
                _ => "live".to_string(),
            };
            let media = Arc::clone(&self.media);
            let owner_node = *old_node;
            let stream = stream_id.clone();
            self.rt_handle.spawn(async move {
                media
                    .unsubscribe_remote_all(owner_node, &app, &stream)
                    .await;
            });
        }
        let ids: Vec<String> = changed.into_iter().map(|(id, _)| id).collect();
        for sid in &ids {
            self.media.evict_init_cache_for_stream(sid);
        }
        self.resubscribe_active_players(&ids);
    }

    /// Re-subscribe local players to their (already-updated) current owner.
    /// Does not unsubscribe — callers that know the previous owner should
    /// unsubscribe from it explicitly first (see `sync_ownership_from_db`).
    fn resubscribe_active_players(&self, stream_ids: &[String]) {
        for sid in stream_ids {
            let sessions: Vec<String> = self
                .db
                .player_list(Some(sid))
                .iter()
                .filter(|p| p.active)
                .map(|p| p.id.clone())
                .collect();
            if sessions.is_empty() {
                continue;
            }
            let app = match self.db.stream_get(sid) {
                crate::db::DbLookup::Ok(s) => s.app,
                _ => "live".to_string(),
            };
            // Re-adding the same session is idempotent, so a sync tick that
            // races a fresh play can no longer leave a leaked ref behind.
            for session in &sessions {
                self.notify_play_subscription(session, &app, sid);
            }
        }
    }

    async fn metrics_loop(self: Arc<Self>) {
        let mut metrics = self.raft.metrics();
        loop {
            let m = metrics.borrow_watched().clone();
            let prev_leader = self
                .last_metrics
                .lock()
                .as_ref()
                .and_then(|x| x.current_leader);
            if prev_leader != m.current_leader {
                crate::log_info!(
                    "Cluster: leader changed {:?} -> {:?}",
                    prev_leader,
                    m.current_leader
                );
            }
            *self.last_metrics.lock() = Some(m);
            self.prune_topology_to_membership();
            if metrics.changed().await.is_err() {
                break;
            }
        }
    }

    async fn health_loop(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(self.config.heartbeat);
        loop {
            ticker.tick().await;
            self.process_state_effects();
            self.retry_pending_drain_clears();
            self.reconcile_ambiguous_acquires();
            self.expire_pending_join_proofs();
            if !self.config.bandwidth_interface.is_empty()
                && !self.bandwidth_probe_inflight.swap(true, Ordering::AcqRel)
            {
                // Never await the probe here: on Windows it spawns PowerShell
                // processes and sleeps between samples, which could delay the
                // heartbeats past the peers' miss limit. The task updates the
                // admission load when it finishes and clears the guard.
                let iface = self.config.bandwidth_interface.clone();
                let max = self.config.bandwidth_max_mbps;
                let mode = self.config.bandwidth_mode;
                let admission = Arc::clone(&self.admission);
                let in_flight = Arc::clone(&self.bandwidth_probe_inflight);
                tokio::task::spawn_blocking(move || {
                    match measure_interface_utilization(&iface, max, mode) {
                        Ok(load) => admission.update_load(load),
                        Err(e) => crate::log_warn!("Cluster bandwidth: {e}"),
                    }
                    in_flight.store(false, Ordering::Release);
                });
            }
            let down = self.health.sweep_stale();
            let metrics = self.last_metrics.lock().clone();
            let is_leader =
                metrics.as_ref().and_then(|m| m.current_leader) == Some(self.config.node_id);
            // Followers: keep OwnershipTracker in sync with Raft-applied SQLite.
            self.sync_ownership_from_db();
            self.reconcile_media_replicas();
            let local_pubs = self
                .db
                .publisher_list_all()
                .iter()
                .filter(|p| p.active)
                .count() as u64;
            let local_players = self
                .db
                .player_list_all()
                .iter()
                .filter(|p| p.active)
                .count() as u64;
            let mut stream_players: std::collections::HashMap<String, u64> =
                std::collections::HashMap::new();
            let mut viewer_players: std::collections::HashMap<String, u64> =
                std::collections::HashMap::new();
            for p in self.db.player_list_all().iter().filter(|p| p.active) {
                *stream_players.entry(p.stream_id.clone()).or_insert(0) += 1;
                if !p.viewer_id.is_empty() {
                    *viewer_players.entry(p.viewer_id.clone()).or_insert(0) += 1;
                }
            }
            let stream_players: Vec<(String, u64)> = stream_players.into_iter().collect();
            let viewer_players: Vec<(String, u64)> = viewer_players.into_iter().collect();
            let advertise = self.config.advertise_control();
            let media_advertise = self.config.advertise_media();
            self.prune_topology_to_membership();
            if !self.members_without_addrs().is_empty()
                && !self.member_lookup_inflight.swap(true, Ordering::AcqRel)
            {
                // Off the heartbeat path: a peer that does not answer must not
                // delay the heartbeats.
                let mgr = Arc::clone(&self);
                tokio::spawn(async move {
                    mgr.learn_missing_members().await;
                    tokio::time::sleep(Duration::from_millis(TOPOLOGY_RECOVERY_RETRY_MS)).await;
                    mgr.member_lookup_inflight.store(false, Ordering::Release);
                });
            }
            // Emit heartbeats concurrently so a few dead peers cannot exceed
            // the stale threshold waiting on sequential 500ms timeouts.
            let peers: Vec<_> = self
                .meta
                .all()
                .into_iter()
                .filter(|(id, _, _)| *id != self.config.node_id)
                .collect();
            let secret = self.config.secret.clone();
            let node_id = self.config.node_id;
            let health = self.health.local().as_str().to_string();
            let load = self.admission.current_load();
            let tls = self.tls_client.clone();
            let node_name = self.config.node_name.clone();
            let heartbeat_timeout =
                network::heartbeat_roundtrip_timeout(self.config.heartbeat_budget_timeout());
            let futs = peers.into_iter().map(|(id, ctrl, _)| {
                let secret = secret.clone();
                let advertise = advertise.clone();
                let media_advertise = media_advertise.clone();
                let health = health.clone();
                let stream_players = stream_players.clone();
                let viewer_players = viewer_players.clone();
                let node_name = node_name.clone();
                let tls = tls.clone();
                async move {
                    let result = network::send_heartbeat_with_timeout(
                        &ctrl,
                        &secret,
                        node_id,
                        network::HeartbeatPayload {
                            health: health.clone(),
                            load,
                            control_addr: advertise,
                            media_addr: media_advertise,
                            publishers: local_pubs,
                            players: local_players,
                            stream_players,
                            viewer_players,
                            node_name,
                        },
                        tls,
                        heartbeat_timeout,
                    )
                    .await;
                    (id, ctrl, result)
                }
            });
            let results = futures::future::join_all(futs).await;
            // A peer that stays unreachable must not log once per heartbeat
            // interval: the first failure warns, the repeats only debug-log,
            // and a successful heartbeat clears the state.
            for (id, ctrl, result) in results {
                match result {
                    Ok(()) => {
                        self.heartbeat_failures.lock().remove(&id);
                    }
                    Err(reason) => {
                        let first = self.heartbeat_failures.lock().insert(id);
                        if first {
                            crate::log_warn!(
                                "Cluster: heartbeat to node {id} at {ctrl} failed: {reason}"
                            );
                        } else {
                            crate::log_debug!(
                                "Cluster: heartbeat to node {id} at {ctrl} still failing: {reason}"
                            );
                        }
                    }
                }
            }
            // Ownership cleanup runs after the heartbeats: `release_owners_for_node`
            // blocks on a Raft write (up to 2s), and blocking before the
            // heartbeat fan-out delays the next cycle past the health tracker's
            // miss limit, so a healthy peer would be marked DOWN.
            if is_leader {
                let grace = self.config.ownership_release_grace();
                for id in self.health.peers_ready_for_ownership_release(grace) {
                    crate::log_info!("Cluster: node {id} DOWN for {:?} — releasing owners", grace);
                    match self.release_owners_for_node_with_fence(id) {
                        Ok(_) => {
                            self.health.mark_ownership_released(id);
                            self.drop_peer_heartbeat_caches(id);
                        }
                        Err(NodeReleaseError { error, .. }) => {
                            crate::log_warn!("Cluster: release owners for {id}: {error:?}")
                        }
                    }
                }
            }
            // Any node retries pending cleanups, not just the leader: a
            // follower forwards the write with the admin proof token, which
            // is exactly what a restarted follower needs to release its own
            // stale rows after `register_session_hooks` supplied the token.
            let pending_cleanups: Vec<(NodeId, u64)> =
                self.pending_node_cleanups.lock().iter().copied().collect();
            for (id, fence) in pending_cleanups {
                match self.release_owners_for_node_fenced(id, fence) {
                    Ok(_) => {
                        self.pending_node_cleanups.lock().remove(&(id, fence));
                        crate::log_info!(
                            "Cluster: finished pending ownership cleanup for removed node {id} \
                             (epoch <= {fence})"
                        );
                    }
                    Err(e) => crate::log_warn!(
                        "Cluster: pending ownership cleanup for removed node {id}: {e:?}"
                    ),
                }
            }
            // Retry a publisher reacquire that failed transiently when the
            // node became ready: the Isolated→Ready transition fires only once.
            if self.recovery_retry_pending.load(Ordering::Acquire)
                && self.health.local() == NodeHealthState::Ready
            {
                self.reconcile_publishers_after_isolation();
            }
            // Drain queued stale-owner releases off the heartbeat path: each
            // write can block up to the 2s Raft timeout, so draining many rows
            // synchronously would delay heartbeats and risk fencing.
            if !self.pending_stream_cleanups.lock().is_empty()
                && !self
                    .pending_cleanup_drain_running
                    .swap(true, Ordering::AcqRel)
            {
                let this = Arc::clone(&self);
                tokio::spawn(async move {
                    this.retry_pending_stream_cleanups();
                    this.pending_cleanup_drain_running
                        .store(false, Ordering::Release);
                });
            }
            // Keep session caches through the DOWN fencing grace so delete
            // finalize still sees remote sessions until ownership is released.
            let _ = down;
            if let Some(m) = metrics {
                let voters: Vec<NodeId> = m.membership_config.membership().voter_ids().collect();
                let alive = self.health.alive_voters(&voters, self.config.node_id);
                let need = voters.len() / 2 + 1;
                if !voters.is_empty() && alive < need {
                    if self.health.local() != NodeHealthState::Isolated {
                        crate::log_warn!("Cluster: quorum lost");
                        self.health.set_local(NodeHealthState::Isolated);
                    }
                } else if self.health.local() == NodeHealthState::Isolated {
                    crate::log_info!("Cluster: quorum restored");
                    let restored = if voters.iter().any(|&id| id == self.config.node_id) {
                        NodeHealthState::Ready
                    } else {
                        NodeHealthState::Learner
                    };
                    self.health.set_local(restored);
                    if restored == NodeHealthState::Ready {
                        self.reconcile_publishers_after_isolation();
                    } else {
                        for p in self.db.publisher_list_all() {
                            self.force_unpublish_and_drain(&p.stream_id);
                        }
                    }
                }
            }
        }
    }

    pub async fn metrics(&self) -> ClusterMetrics {
        self.snapshot_metrics()
    }

    pub fn snapshot_metrics(&self) -> ClusterMetrics {
        let m = self.last_metrics.lock().clone();
        let (is_leader, leader_id, term, last_applied, voter_count, learner_count) = match m {
            Some(ref m) => {
                let voters = m.membership_config.membership().voter_ids().count();
                let learners = m
                    .membership_config
                    .membership()
                    .non_write_voter_ids()
                    .count();
                (
                    m.current_leader == Some(self.config.node_id),
                    m.current_leader,
                    m.current_term,
                    m.last_applied.map(|l| l.index),
                    voters,
                    learners,
                )
            }
            None => (false, None, 0, None, 0, 0),
        };
        ClusterMetrics {
            node_id: self.config.node_id,
            health: self.health.local().as_str().to_string(),
            load: self.admission.current_load(),
            is_leader,
            leader_id,
            current_term: term,
            last_applied,
            voter_count,
            learner_count,
            peer_count: self.health.peers_snapshot().len(),
            media_peers: self.media.peer_count(),
            owned_streams: self
                .db
                .stream_owner_list()
                .iter()
                .filter(|o| o.owner_node_id == self.config.node_id)
                .count(),
        }
    }

    pub fn cluster_id(&self) -> String {
        self.db
            .setting_get(CLUSTER_ID_SETTING)
            .unwrap_or_else(|| format!("node-{}", self.config.node_id))
    }

    pub fn cluster_status_json(&self) -> serde_json::Value {
        let m = self.snapshot_metrics();
        let peers = self.health.peers_snapshot();
        // Match per-node `healthy` in `nodes_info`: ISOLATED (and DOWN) are
        // unavailable even though heartbeats may still arrive during a partition.
        let peer_unavail =
            |s: NodeHealthState| matches!(s, NodeHealthState::Down | NodeHealthState::Isolated);
        let healthy = peers.iter().filter(|(_, p)| !peer_unavail(p.state)).count()
            + if !peer_unavail(self.health.local()) {
                1
            } else {
                0
            };
        let unavailable = peers.iter().filter(|(_, p)| peer_unavail(p.state)).count()
            + usize::from(peer_unavail(self.health.local()));
        let pubs = self
            .db
            .publisher_list_all()
            .iter()
            .filter(|p| p.active)
            .count() as u64;
        let players = self
            .db
            .player_list_all()
            .iter()
            .filter(|p| p.active)
            .count() as u64;
        let peer_counts = self.peer_session_counts.lock();
        let peer_pubs: u64 = peer_counts.values().map(|(p, _)| *p).sum();
        let peer_players: u64 = peer_counts.values().map(|(_, pl)| *pl).sum();
        drop(peer_counts);
        let total_publishers = pubs.saturating_add(peer_pubs);
        let total_players = players.saturating_add(peer_players);
        let load = self.admission.current_load();
        let cap = if self.config.bandwidth_max_mbps > 0.0 {
            self.config.bandwidth_max_mbps
        } else {
            0.0
        };
        let approx_mbps = load * cap;
        // Heartbeats carry each peer's load ratio; assume shared capacity
        // config when summing cluster-wide Mbps (per-node capacity overrides
        // are not replicated).
        let peer_mbps: f64 = peers.iter().map(|(_, p)| p.load * cap).sum();
        let total_mbps = approx_mbps + peer_mbps;
        serde_json::json!({
            "enabled": true,
            "cluster_id": self.cluster_id(),
            "node_id": m.node_id,
            "node_name": display_name(m.node_id, self.config.node_name.as_deref()),
            "role": if m.is_leader { "leader" } else if self.health.local() == NodeHealthState::Learner {
                "learner"
            } else {
                "follower"
            },
            "leader_id": m.leader_id,
            "term": m.current_term,
            "quorum": self.health.local() != NodeHealthState::Isolated,
            "state": m.health.to_lowercase(),
            "voter_count": m.voter_count,
            "learner_count": m.learner_count,
            "healthy_nodes": healthy,
            "unavailable_nodes": unavailable,
            "total_publishers": total_publishers,
            "total_players": total_players,
            "local_publishers": pubs,
            "local_players": players,
            "total_rx_mbps": total_mbps,
            "total_tx_mbps": total_mbps,
            "load": {
                "rx_mbps": approx_mbps,
                "tx_mbps": approx_mbps,
                "capacity_mbps": cap,
                "admission": if self.admission.should_accept_new_publish() { "ready" } else { "draining" }
            },
            "owned_streams": m.owned_streams,
            "media": self.media_status_json(),
        })
    }

    /// Media-plane backpressure view: per-peer live-media queue depth, age,
    /// drops by class, resyncs and connection counters, plus the local
    /// export/inject queues.
    pub fn media_status_json(&self) -> serde_json::Value {
        let mut v = serde_json::to_value(self.media.media_stats()).unwrap_or_default();
        if let Some(obj) = v.as_object_mut() {
            obj.insert(
                "export_queue".into(),
                serde_json::to_value(self.export_q.stats()).unwrap_or_default(),
            );
            obj.insert(
                "inject_queue".into(),
                serde_json::to_value(self.inject.stats()).unwrap_or_default(),
            );
        }
        v
    }

    pub fn health_cluster_block(&self) -> serde_json::Value {
        let status = self.cluster_status_json();
        serde_json::json!({
            "enabled": true,
            "cluster_id": status.get("cluster_id"),
            "node_id": status.get("node_id"),
            "node_name": status.get("node_name"),
            "role": status.get("role"),
            "leader_id": status.get("leader_id"),
            "term": status.get("term"),
            "quorum": status.get("quorum"),
            "state": status.get("state"),
            "load": status.get("load"),
        })
    }

    pub fn nodes_info(&self) -> Vec<NodeInfo> {
        let m = self.snapshot_metrics();
        let cap = self.config.bandwidth_max_mbps;
        let load = m.load;
        let approx = load * cap;
        let voter_ids: std::collections::HashSet<NodeId> = self
            .last_metrics
            .lock()
            .as_ref()
            .map(|rm| rm.membership_config.membership().voter_ids().collect())
            .unwrap_or_default();

        let local_state = self.health.local();
        let mut out = vec![NodeInfo {
            id: self.config.node_id,
            name: display_name(self.config.node_id, self.config.node_name.as_deref()),
            role: if m.is_leader {
                "leader".into()
            } else if local_state == NodeHealthState::Learner {
                "learner".into()
            } else {
                "follower".into()
            },
            voter: voter_ids.contains(&self.config.node_id) || m.is_leader || m.voter_count > 0,
            state: local_state.as_str().to_lowercase(),
            healthy: !matches!(
                local_state,
                NodeHealthState::Down | NodeHealthState::Isolated
            ),
            rx_mbps: approx,
            tx_mbps: approx,
            capacity_mbps: cap,
            publishers: self
                .db
                .publisher_list_all()
                .iter()
                .filter(|p| p.active)
                .count(),
            players: self
                .db
                .player_list_all()
                .iter()
                .filter(|p| p.active)
                .count(),
            last_heartbeat: "local".into(),
            control_addr: self.meta.get(self.config.node_id).map(|(c, _)| c),
            media_addr: self.meta.get(self.config.node_id).map(|(_, med)| med),
        }];
        // Fix local voter flag from membership when available
        if let Some(rm) = self.last_metrics.lock().as_ref() {
            let voters: std::collections::HashSet<_> =
                rm.membership_config.membership().voter_ids().collect();
            out[0].voter = voters.contains(&self.config.node_id);
        }

        for (id, peer) in self.health.peers_snapshot() {
            let age = peer.last_seen.elapsed().as_secs();
            let is_voter = voter_ids.contains(&id);
            let (peer_pubs, peer_players) = self
                .peer_session_counts
                .lock()
                .get(&id)
                .copied()
                .unwrap_or((0, 0));
            out.push(NodeInfo {
                id,
                name: display_name(id, peer.name.as_deref()),
                role: if Some(id) == m.leader_id {
                    "leader".into()
                } else if peer.state == NodeHealthState::Learner || !is_voter {
                    "learner".into()
                } else {
                    "follower".into()
                },
                voter: is_voter,
                state: peer.state.as_str().to_lowercase(),
                healthy: !matches!(
                    peer.state,
                    NodeHealthState::Down | NodeHealthState::Isolated
                ),
                rx_mbps: peer.load * cap,
                tx_mbps: peer.load * cap,
                capacity_mbps: cap,
                publishers: peer_pubs as usize,
                players: peer_players as usize,
                last_heartbeat: format!("{age}s ago"),
                control_addr: if peer.control_addr.is_empty() {
                    None
                } else {
                    Some(peer.control_addr)
                },
                media_addr: if peer.media_addr.is_empty() {
                    None
                } else {
                    Some(peer.media_addr)
                },
            });
        }
        out
    }

    /// Deterministic replica placement: the first `media_replicas` other
    /// member node IDs (excluding `owner_node` and anything in `exclude`),
    /// sorted by ID so every node computes the same set independently —
    /// `meta.all()`'s HashMap iteration order is not consistent across
    /// processes and cannot be used directly for a cluster-wide agreement.
    fn standby_candidates(&self, owner_node: Option<NodeId>, exclude: &[NodeId]) -> Vec<NodeId> {
        if self.config.media_replicas == 0 {
            return Vec::new();
        }
        let peers = self.health.peers_snapshot();
        let peer_state = |id: NodeId| -> Option<NodeHealthState> {
            peers
                .iter()
                .find(|(pid, _)| *pid == id)
                .map(|(_, p)| p.state)
        };
        let mut candidates: Vec<NodeId> = self
            .meta
            .all()
            .into_iter()
            .map(|(id, _, _)| id)
            .filter(|id| !exclude.contains(id) && owner_node.map(|o| o != *id).unwrap_or(true))
            .filter(|id| {
                // Local node is always eligible; peers must not be DOWN/ISOLATED.
                *id == self.config.node_id
                    || !matches!(
                        peer_state(*id),
                        Some(NodeHealthState::Down) | Some(NodeHealthState::Isolated) | None
                    )
            })
            .collect();
        candidates.sort_unstable();
        candidates.truncate(self.config.media_replicas as usize);
        candidates
    }

    /// Subscribe to (or drop) each stream's owner as a standby replica when
    /// this node enters or leaves the deterministic replica placement,
    /// reusing the normal Subscribe/InitCache/MediaFrame path so standbys
    /// actually receive continuous media instead of just being reported.
    fn reconcile_media_replicas(&self) {
        if self.config.media_replicas == 0 {
            return;
        }
        let mut desired: std::collections::HashMap<(String, String), NodeId> =
            std::collections::HashMap::new();
        for s in self.db.stream_list() {
            let Some(owner) = self.db.stream_owner_get(&s.id) else {
                continue;
            };
            if owner.owner_node_id == self.config.node_id {
                continue;
            }
            let candidates = self.standby_candidates(Some(owner.owner_node_id), &[]);
            if candidates.contains(&self.config.node_id) {
                desired.insert((s.app, s.id), owner.owner_node_id);
            }
        }

        // (app, stream, old_owner_to_drop, new_owner_to_subscribe)
        let mut ops: Vec<(String, String, Option<NodeId>, Option<NodeId>)> = Vec::new();
        {
            let mut current = self.standby_subs.lock();
            for (key, &new_owner) in &desired {
                match current.get(key) {
                    Some(&old_owner) if old_owner == new_owner => {}
                    Some(&old_owner) => ops.push((
                        key.0.clone(),
                        key.1.clone(),
                        Some(old_owner),
                        Some(new_owner),
                    )),
                    None => ops.push((key.0.clone(), key.1.clone(), None, Some(new_owner))),
                }
            }
            for (key, &old_owner) in current.iter() {
                if !desired.contains_key(key) {
                    ops.push((key.0.clone(), key.1.clone(), Some(old_owner), None));
                }
            }
            *current = desired;
        }

        for (app, stream_id, old_owner, new_owner) in ops {
            if let Some(old) = old_owner {
                let media = Arc::clone(&self.media);
                let app_u = app.clone();
                let stream_u = stream_id.clone();
                self.rt_handle.spawn(async move {
                    media
                        .unsubscribe_remote(STANDBY_SUB_OWNER, old, &app_u, &stream_u)
                        .await;
                });
            }
            if let Some(new_owner) = new_owner {
                let Some((_, media_addr)) = self.meta.get(new_owner).filter(|(_, m)| !m.is_empty())
                else {
                    // The owner's media address is not known yet — either absent
                    // from `meta`, or the empty string
                    // `restore_topology_from_membership` seeds for a peer whose
                    // address has not been learned since the restart (which it
                    // marks Ready all the same). `subscribe_remote` takes an
                    // empty address without erroring — it keeps the refcount and
                    // skips the dial — so treating it as known would strand the
                    // replica. `standby_subs` was already advanced to the
                    // intended owner above, which would make the unchanged key a
                    // no-op on every later tick — drop the key again so the next
                    // tick re-emits the subscribe once the address is known.
                    self.standby_subs
                        .lock()
                        .remove(&(app.clone(), stream_id.clone()));
                    continue;
                };
                let epoch = self
                    .db
                    .stream_owner_get(&stream_id)
                    .map(|o| o.epoch)
                    .unwrap_or(0);
                let media = Arc::clone(&self.media);
                let standby_subs = Arc::clone(&self.standby_subs);
                let app_key = app.clone();
                let stream_key = stream_id.clone();
                self.rt_handle.spawn(async move {
                    let ok = media
                        .subscribe_remote(
                            &media_addr,
                            new_owner,
                            &app,
                            &stream_id,
                            epoch,
                            STANDBY_SUB_OWNER,
                        )
                        .await;
                    if !ok {
                        // Sole Subscribe send failed and hub rolled back —
                        // drop optimistic standby bookkeeping so the next
                        // reconcile tick retries (same class as empty media_addr).
                        // Only clear if this entry still names the owner we
                        // tried; a newer reconcile may already have replaced it.
                        let key = (app_key, stream_key);
                        let mut guard = standby_subs.lock();
                        if guard.get(&key) == Some(&new_owner) {
                            guard.remove(&key);
                        }
                    }
                });
            }
        }
    }

    pub fn streams_info(&self) -> Vec<ClusterStreamInfo> {
        let peer_stream = self.peer_stream_players.lock().clone();
        self.db
            .stream_list()
            .into_iter()
            .map(|s| {
                let owner = self.db.stream_owner_get(&s.id);
                let subscribed = self.media.subscribed_nodes_for(&s.app, &s.id);
                let local_players = self
                    .db
                    .player_list(Some(&s.id))
                    .iter()
                    .filter(|p| p.active)
                    .count();
                let remote_players: u64 = peer_stream
                    .values()
                    .map(|m| m.get(&s.id).copied().unwrap_or(0))
                    .sum();
                // Standby placement must match reconcile_media_replicas()'s own
                // computation exactly (no extra exclusions) — a standby node
                // subscribes through the same SubscriptionTable as an ordinary
                // viewer, so excluding `subscribed` here would silently report
                // a different node than the one actually replicating.
                let standby = self.standby_candidates(owner.as_ref().map(|o| o.owner_node_id), &[]);
                ClusterStreamInfo {
                    stream_id: s.id,
                    owner_node_id: owner.as_ref().map(|o| o.owner_node_id),
                    epoch: owner.as_ref().map(|o| o.epoch),
                    subscribed_nodes: subscribed,
                    standby_nodes: standby,
                    cluster_players: local_players.saturating_add(remote_players as usize),
                }
            })
            .collect()
    }

    pub fn aggregate_stats_json(&self) -> serde_json::Value {
        let status = self.cluster_status_json();
        serde_json::json!({
            "cluster": {
                "enabled": true,
                "cluster_id": status.get("cluster_id"),
                "total_publishers": status.get("total_publishers"),
                "total_players": status.get("total_players"),
                "total_rx_mbps": status.get("total_rx_mbps"),
                "total_tx_mbps": status.get("total_tx_mbps"),
                "healthy_nodes": status.get("healthy_nodes"),
                "voter_count": status.get("voter_count"),
            }
        })
    }

    pub async fn shutdown(&self) {
        self.health.set_local(NodeHealthState::Leaving);
        self.admission.force_drain();
        self.media.shutdown();
        let _ = self.raft.shutdown().await;
    }

    /// Sync wrapper for graceful shutdown from non-async contexts.
    pub fn shutdown_blocking(&self) {
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| {
                self.rt_handle.block_on(self.shutdown());
            });
        } else {
            self.rt_handle.block_on(self.shutdown());
        }
    }
}

#[allow(dead_code)]
fn _cluster_manager_markers() {}

#[cfg(test)]
mod heartbeat_routing_tests {
    use super::*;

    #[test]
    fn plaintext_heartbeat_ignores_peer_supplied_routing_addrs() {
        let (ctrl, media) = heartbeat_routing_addrs(
            false,
            "attacker:1940",
            "attacker:1941",
            Some(("victim:1940", "victim:1941")),
        );
        assert_eq!(ctrl.as_deref(), Some("victim:1940"));
        assert_eq!(media.as_deref(), Some("victim:1941"));
    }

    #[test]
    fn rejected_peer_addr_warns_once_per_value() {
        let seen = Mutex::new(std::collections::HashMap::new());
        assert!(note_rejected_peer_addr(&seen, 7, 0, "a"));
        assert!(!note_rejected_peer_addr(&seen, 7, 0, "a"));
        assert!(note_rejected_peer_addr(&seen, 7, 0, "b"));
        assert!(note_rejected_peer_addr(&seen, 8, 0, "a"));
        assert!(note_rejected_peer_addr(&seen, 7, 1, "a"));
        assert!(!note_rejected_peer_addr(&seen, 7, 1, "a"));
    }

    #[test]
    fn mtls_heartbeat_accepts_peer_supplied_routing_addrs() {
        let (ctrl, media) = heartbeat_routing_addrs(
            true,
            "new-ctrl:1940",
            "new-media:1941",
            Some(("old-ctrl:1940", "old-media:1941")),
        );
        assert_eq!(ctrl.as_deref(), Some("new-ctrl:1940"));
        assert_eq!(media.as_deref(), Some("new-media:1941"));
    }

    #[test]
    fn purge_expired_admin_proofs_drops_stale_entries() {
        let mut map = HashMap::new();
        map.insert(
            "stale-proof".to_string(),
            Instant::now() - ADMIN_PROOF_REPLAY_TTL - Duration::from_secs(1),
        );
        ClusterManager::purge_expired_admin_proofs(&mut map, Instant::now());
        assert!(map.is_empty());
    }

    #[test]
    fn fresh_admin_proofs_are_unique_and_payload_bound() {
        let token: String = (0u8..24).map(|i| char::from(b'a' + (i % 26))).collect();
        let payload = "AdminDrain:2";
        let first = ClusterManager::mint_fresh_admin_proof(&token, payload);
        let second = ClusterManager::mint_fresh_admin_proof(&token, payload);
        assert_ne!(first, second);
        assert!(ClusterManager::admin_proof_signature_valid(
            &token, payload, &first
        ));
        assert!(ClusterManager::admin_proof_signature_valid(
            &token, payload, &second
        ));
        assert!(!ClusterManager::admin_proof_signature_valid(
            &token,
            "AdminResume:2",
            &first
        ));
    }
}

/// In-process tests against real loopback nodes. Every node binds fresh
/// ephemeral ports (`free_port`), so tests never collide with each other or
/// with `tests/cluster_ha.rs`.
#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

    use tempfile::TempDir;

    use super::*;
    use crate::cluster::network::ControlMessage;
    use crate::db::{DbLookup, Player, Publisher};

    const TOKEN: &str = "manager-unit-test-api-token-0123456789";

    fn secret() -> String {
        "manager-unit-test-cluster-secret-0123456789".to_string()
    }

    fn free_port() -> u16 {
        // Ephemeral `bind(0)` ports can be handed out again as soon as the
        // probe listener drops, so two parallel tests can end up with the same
        // port. Hand out a monotonically increasing range instead.
        static NEXT_PORT: AtomicU32 = AtomicU32::new(32000);
        loop {
            let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
            let port = u16::try_from(port % 30000 + 20000).unwrap_or(20000);
            if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
                return port;
            }
        }
    }

    /// An address nothing listens on (connection refused immediately).
    fn dead_addr() -> String {
        format!("127.0.0.1:{}", free_port())
    }

    fn node_cfg(node_id: u64, bootstrap: bool, join: Option<String>) -> ClusterConfig {
        let mut cfg = ClusterConfig {
            enabled: true,
            node_id,
            bind: format!("127.0.0.1:{}", free_port()),
            media_bind: format!("127.0.0.1:{}", free_port()),
            bootstrap,
            join,
            secret: secret(),
            heartbeat: Duration::from_millis(100),
            allow_loopback_peer_addrs: true,
            ..Default::default()
        };
        cfg.advertise_addr = Some(cfg.bind.clone());
        cfg.media_advertise_addr = Some(cfg.media_bind.clone());
        cfg
    }

    fn stream(id: &str) -> Stream {
        let key = |prefix: &str| format!("{prefix}_{id:x<32}");
        Stream {
            id: id.into(),
            name: id.into(),
            app: "live".into(),
            publish_key: key("pub"),
            play_key: key("play"),
            stats_key: key("stat"),
            enabled: true,
            created_at: 1,
        }
    }

    fn viewer(stream_id: &str, id: &str) -> StreamViewer {
        StreamViewer {
            id: id.into(),
            stream_id: stream_id.into(),
            name: id.into(),
            play_key: format!("pk_{id:y<32}"),
            enabled: true,
            created_at: 2,
        }
    }

    fn publisher(id: &str, stream_id: &str) -> Publisher {
        Publisher {
            id: id.into(),
            stream_id: stream_id.into(),
            app: "live".into(),
            stream_name: stream_id.into(),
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
            active: true,
            ..Default::default()
        }
    }

    /// Observable side of the [`SessionHooks`] a test node was given.
    #[derive(Clone)]
    struct Hooks {
        deleted: Arc<parking_lot::Mutex<std::collections::HashSet<String>>>,
        revoked: Arc<parking_lot::Mutex<HashMap<String, Instant>>>,
        token: Arc<parking_lot::RwLock<String>>,
        forced: Arc<parking_lot::Mutex<Vec<String>>>,
        sessions: Arc<AtomicU64>,
    }

    impl Hooks {
        fn new() -> Self {
            Self {
                deleted: Arc::default(),
                revoked: Arc::default(),
                token: Arc::new(parking_lot::RwLock::new(TOKEN.to_string())),
                forced: Arc::default(),
                sessions: Arc::new(AtomicU64::new(0)),
            }
        }

        fn session_hooks(&self) -> SessionHooks {
            let forced = Arc::clone(&self.forced);
            let sessions = Arc::clone(&self.sessions);
            SessionHooks {
                deleted_streams: Arc::clone(&self.deleted),
                revoked_viewers: Arc::clone(&self.revoked),
                api_token: Arc::clone(&self.token),
                force_unpublish_stream: Arc::new(move |s: &str| forced.lock().push(s.to_string())),
                retag_stream_epoch: Arc::new(|_: &str, _: u64| true),
                local_stream_sessions: Arc::new(move |_: &str| sessions.load(Ordering::SeqCst)),
            }
        }
    }

    struct Node {
        mgr: Arc<ClusterManager>,
        hooks: Hooks,
        db_path: std::path::PathBuf,
        _dir: Arc<TempDir>,
    }

    async fn start_in(cfg: ClusterConfig, dir: Arc<TempDir>) -> Node {
        let db_path = dir.path().join(format!("n{}.db", cfg.node_id));
        let db = Arc::new(Db::open(db_path.to_str().unwrap()).unwrap());
        let mgr = match ClusterManager::start(cfg, db, tokio::runtime::Handle::current()).await {
            Ok(m) => m,
            Err(e) => panic!("start cluster node: {e}"),
        };
        let hooks = Hooks::new();
        mgr.register_session_hooks(hooks.session_hooks());
        Node {
            mgr,
            hooks,
            db_path,
            _dir: dir,
        }
    }

    async fn bootstrap(node_id: u64, tweak: impl FnOnce(&mut ClusterConfig)) -> Node {
        let mut cfg = node_cfg(node_id, true, None);
        tweak(&mut cfg);
        let node = start_in(cfg, Arc::new(TempDir::new().unwrap())).await;
        assert!(
            wait_until(Duration::from_secs(10), || node
                .mgr
                .snapshot_metrics()
                .is_leader)
            .await,
            "bootstrap node never became leader"
        );
        node
    }

    async fn join(leader: &Node, node_id: u64, join_addr: String) -> Node {
        let mut cfg = node_cfg(node_id, false, Some(join_addr));
        cfg.join_proof = leader
            .mgr
            .mint_join_proof(node_id, &cfg.bind, &cfg.media_bind)
            .expect("mint join proof");
        start_in(cfg, Arc::new(TempDir::new().unwrap())).await
    }

    async fn wait_until(timeout: Duration, mut f: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if f() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Add a Raft learner that never answers, so topology pruning keeps it
    /// while every RPC to it fails fast with "connection refused".
    async fn add_dead_learner(mgr: &ClusterManager, id: NodeId, with_meta: bool) {
        let ctrl = dead_addr();
        mgr.raft()
            .add_learner(id, BasicNode { addr: ctrl.clone() }, false)
            .await
            .expect("add non-blocking learner");
        if with_meta {
            mgr.meta().set_addrs(id, ctrl, dead_addr());
        }
        mgr.health()
            .note_peer(id, NodeHealthState::Ready, 0.0, None, None);
    }

    /// Propose an ownership change straight through Raft, bypassing the
    /// manager's own tracker update, as a replicated apply from another node
    /// would look to this node.
    async fn raw_write(mgr: &ClusterManager, cmd: ClusterCommand) {
        mgr.raft().client_write(cmd).await.expect("raft write");
    }

    fn raw_acquire(stream_id: &str, node_id: NodeId) -> ClusterCommand {
        ClusterCommand::AcquireStreamOwner {
            stream_id: stream_id.into(),
            node_id,
            epoch: 0,
            acquired_at: 1,
        }
    }

    /// A peer heartbeat payload with the given advertised health.
    fn heartbeat(node_id: NodeId, health: &str) -> network::HeartbeatInfo {
        network::HeartbeatInfo {
            node_id,
            health: health.into(),
            load: 0.0,
            control_addr: String::new(),
            media_addr: String::new(),
            publishers: 0,
            players: 0,
            stream_players: Vec::new(),
            viewer_players: Vec::new(),
            node_name: None,
        }
    }

    /// Retry a membership change while a previous one is still in flight.
    async fn promote(mgr: &ClusterManager, id: NodeId) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match mgr.promote_learner(id).await {
                Ok(()) => return,
                Err(e) if Instant::now() < deadline => {
                    let _ = e;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("promote {id}: {e}"),
            }
        }
    }

    fn start_err(res: Result<Arc<ClusterManager>, String>) -> String {
        match res {
            Ok(_) => panic!("start unexpectedly succeeded"),
            Err(e) => e,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn start_rejects_invalid_configs() {
        let rt = tokio::runtime::Handle::current();
        // Cluster startup rejects in-memory databases: Raft needs a file to
        // fsync. Keep every case here file-backed so each one reaches the
        // config/bind failure it is actually asserting.
        let dir = tempfile::tempdir().unwrap();
        let next_db = std::sync::atomic::AtomicU32::new(0);
        let db = || {
            let n = next_db.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = dir.path().join(format!("cfg-{n}.db"));
            Arc::new(Db::open(path.to_str().unwrap()).unwrap())
        };

        let mut cfg = node_cfg(1, true, None);
        cfg.enabled = false;
        let err = start_err(ClusterManager::start(cfg, db(), rt.clone()).await);
        assert!(err.contains("CLUSTER_ENABLED=false"));

        let cfg = node_cfg(0, true, None);
        let err = start_err(ClusterManager::start(cfg, db(), rt.clone()).await);
        assert!(err.contains("CLUSTER_NODE_ID"));

        // A fresh join into a DB that already holds app data is refused.
        let populated = db();
        populated.stream_add(&stream("pre")).unwrap();
        let cfg = node_cfg(2, false, Some(dead_addr()));
        assert!(
            ClusterManager::start(cfg, populated, rt.clone())
                .await
                .is_err()
        );

        // Control / media port already in use.
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let taken_addr = taken.local_addr().unwrap().to_string();
        let mut cfg = node_cfg(3, true, None);
        cfg.bind = taken_addr.clone();
        let err = start_err(ClusterManager::start(cfg, db(), rt.clone()).await);
        assert!(err.contains("CLUSTER_BIND"));
        let mut cfg = node_cfg(4, true, None);
        cfg.media_bind = taken_addr;
        assert!(ClusterManager::start(cfg, db(), rt.clone()).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_node_accessors_and_durable_writes() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        assert_eq!(m.node_id(), 1);
        assert!(m.raft().metrics().borrow_watched().current_leader == Some(1));
        assert_eq!(
            m.db.with_conn(|conn| conn
                .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                .unwrap()),
            2,
            "cluster startup must make Raft votes/log entries power-loss durable"
        );
        assert!(m.meta().get(1).is_some());
        assert_eq!(m.media().peer_count(), 0);
        assert!(m.ownership().get("none").is_none());
        assert_eq!(m.health().local(), NodeHealthState::Ready);
        assert!(m.admission().should_accept_new_publish());
        assert!(m.should_accept_new_play());
        assert!(
            !m.cluster_id().starts_with("node-"),
            "bootstrap sets a UUID"
        );
        m.enqueue_export(ExportedFrame {
            app: "live".into(),
            stream: "nobody".into(),
            epoch: 1,
            frame_type: 9,
            timestamp: 0,
            hint: librtmp2::DeliveryHint::Droppable,
            payload: vec![0x17, 0x01],
        });
        assert!(m.drain_injects().is_empty());

        let s = stream("s1");
        let dv = m.create_stream(&s).expect("create");
        assert_eq!(dv.play_key, s.play_key);
        assert_eq!(m.create_stream(&s), Err(CoordError::Duplicate));
        let v2 = viewer("s1", "v2");
        m.create_viewer(&v2).unwrap();
        assert_eq!(m.create_viewer(&v2), Err(CoordError::Duplicate));
        m.delete_viewer("s1", "v2").unwrap();
        assert_eq!(m.delete_viewer("s1", &dv.id), Err(CoordError::Conflict));
        m.set_stream_enabled("s1", false).unwrap();
        assert_eq!(
            m.set_stream_enabled("ghost", true),
            Err(CoordError::NotFound)
        );
        m.set_stream_enabled("s1", true).unwrap();

        // Raft side effects flow into the registered session hooks.
        m.set_api_token("rotated-api-token").unwrap();
        m.poll_side_effects();
        assert!(
            wait_until(Duration::from_secs(5), || *n.hooks.token.read()
                == "rotated-api-token")
            .await
        );
        *n.hooks.token.write() = TOKEN.to_string();

        assert_eq!(m.begin_delete_stream("ghost"), Err(CoordError::NotFound));
        m.begin_delete_stream("s1").unwrap();
        m.poll_side_effects();
        assert!(
            wait_until(Duration::from_secs(5), || n
                .hooks
                .deleted
                .lock()
                .contains("s1"))
            .await
        );
        m.finalize_delete_stream("s1").unwrap();
        m.poll_side_effects();
        assert!(
            wait_until(Duration::from_secs(5), || !n
                .hooks
                .deleted
                .lock()
                .contains("s1"))
            .await
        );
        assert!(matches!(m.db().stream_get("s1"), DbLookup::Missing));

        // Viewer delete propagates a revoke marker.
        let s2 = stream("s2");
        m.create_stream(&s2).unwrap();
        m.create_viewer(&viewer("s2", "v3")).unwrap();
        m.delete_viewer("s2", "v3").unwrap();
        m.poll_side_effects();
        assert!(
            wait_until(Duration::from_secs(5), || n
                .hooks
                .revoked
                .lock()
                .contains_key("v3"))
            .await
        );

        let stats = m.local_stream_stats_json("s2");
        assert_eq!(stats["stream_id"], "s2");
        assert_eq!(stats["owner_node_id"], 1);
        assert_eq!(stats["publishers"], 0);

        m.shutdown().await;
        assert_eq!(m.health().local(), NodeHealthState::Leaving);
        assert!(!m.admission().should_accept_new_publish());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ownership_admission_and_ambiguous_acquires() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        let s = stream("own");
        let dv = m.create_stream(&s).unwrap();
        assert!(m.db().player_try_acquire(&player("p1", "own", &dv.id)));

        m.health().set_local(NodeHealthState::Isolated);
        assert!(matches!(
            m.acquire_stream_owner("own", 1, 0, 1),
            Err(CoordError::Cluster(msg)) if msg.contains("quorum")
        ));
        m.health().set_local(NodeHealthState::Ready);
        m.admission().force_drain();
        assert!(matches!(
            m.acquire_stream_owner("own", 1, 0, 1),
            Err(CoordError::Cluster(msg)) if msg.contains("draining")
        ));
        m.admission().force_resume();

        let epoch = m.acquire_stream_owner("own", 1, 0, 10).unwrap();
        assert_eq!(m.ownership().get("own"), Some((1, epoch)));
        assert_eq!(m.snapshot_metrics().owned_streams, 1);
        assert_eq!(
            m.acquire_stream_owner("own", 2, 0, 11),
            Err(CoordError::Conflict)
        );
        assert_eq!(
            m.acquire_stream_owner("missing", 1, 0, 11),
            Err(CoordError::NotFound)
        );
        m.release_stream_owner("own", epoch).unwrap();
        assert!(m.ownership().get("own").is_none());

        m.acquire_stream_owner("own", 7, 0, 12).unwrap();
        m.release_owners_for_node(7).unwrap();
        assert!(m.db().stream_owner_get("own").is_none());

        // A timed-out acquire whose write never landed is kept for retry.
        m.pending_ambiguous_acquires
            .lock()
            .push(("never-landed".into(), 1, 5, Instant::now()));
        m.reconcile_ambiguous_acquires();
        assert!(
            wait_until(Duration::from_secs(2), || m
                .pending_ambiguous_acquires
                .lock()
                .iter()
                .any(|(s, _, _, _)| s == "never-landed"))
            .await
        );
        // One superseded by a different acquire is dropped; one that did land
        // for us is released.
        m.acquire_stream_owner("own", 1, 0, 77).unwrap();
        m.pending_ambiguous_acquires
            .lock()
            .push(("own".into(), 2, 77, Instant::now()));
        m.reconcile_ambiguous_acquires();
        assert!(m.db().stream_owner_get("own").is_some());
        m.pending_ambiguous_acquires
            .lock()
            .push(("own".into(), 1, 77, Instant::now()));
        m.reconcile_ambiguous_acquires();
        assert!(
            wait_until(Duration::from_secs(5), || m
                .db()
                .stream_owner_get("own")
                .is_none())
            .await
        );
        assert!(
            !m.pending_ambiguous_acquires
                .lock()
                .iter()
                .any(|(s, _, _, _)| s == "own")
        );
    }

    /// An acquire whose write failed before Raft answered is queued for
    /// reconciliation: the same write is not queued twice, a record whose
    /// write is still open is kept, and a record whose write landed after all
    /// is released.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ambiguous_acquires_are_queued_once_and_released_once_they_land() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("amb")).unwrap();

        // The same write is queued once: a second queue of the identical
        // record must not grow the list.
        m.queue_ambiguous_acquire("amb".into(), 1, 5);
        m.queue_ambiguous_acquire("amb".into(), 1, 5);
        assert_eq!(m.pending_ambiguous_acquires.lock().len(), 1);

        // The write is still open: the record is kept for the next tick.
        m.reconcile_ambiguous_acquires();
        assert_eq!(m.pending_ambiguous_acquires.lock().len(), 1);

        // The write landed after all: the unclaimed reservation is released.
        m.acquire_stream_owner("amb", 1, 0, 5).unwrap();
        m.reconcile_ambiguous_acquires();
        assert!(
            wait_until(Duration::from_secs(5), || m
                .db()
                .stream_owner_get("amb")
                .is_none())
            .await
        );
        assert!(
            !m.pending_ambiguous_acquires
                .lock()
                .iter()
                .any(|(s, _, _, _)| s == "amb")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn create_stream_after_shutdown_is_marked_ambiguous() {
        let n = bootstrap(1, |_| {}).await;
        n.mgr.shutdown().await;
        let s = stream("amb-create");
        let err = n.mgr.create_stream(&s).expect_err("shutdown write failed");
        assert!(err.cluster_write_may_have_committed(), "{err:?}");
        assert!(err.to_string().contains("raft write"), "{err}");
    }
    #[test]
    fn dispatched_write_errors_are_marked_ambiguous() {
        let dispatched = WriteFailure::Dispatched(CoordError::Cluster(
            "connection reset after dispatch".into(),
        ))
        .into_ambiguous_coord_error();
        assert!(dispatched.cluster_write_may_have_committed());

        let undispatched = WriteFailure::Undispatched(CoordError::Cluster(
            "no leader available to forward write".into(),
        ))
        .into_ambiguous_coord_error();
        assert!(!undispatched.cluster_write_may_have_committed());
    }

    /// The pending ambiguous-acquire list is bounded: the overflow is reported
    /// instead of growing the list without limit.
    ///
    /// A current-thread runtime keeps the manager's background health loop
    /// parked while the synchronous insert/assert block runs, so the count is
    /// not drained by a concurrent reconcile tick.
    #[tokio::test]
    async fn ambiguous_acquire_list_reports_its_overflow() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        for i in 0..=MAX_PENDING_AMBIGUOUS_ACQUIRES {
            m.queue_ambiguous_acquire(format!("s{i}"), 1, i as i64);
        }
        assert_eq!(
            m.pending_ambiguous_acquires.lock().len(),
            MAX_PENDING_AMBIGUOUS_ACQUIRES + 1
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconcile_keeps_pending_acquire_when_publisher_lookup_fails() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("fx")).unwrap();
        let epoch = m.acquire_stream_owner("fx", 1, 0, 21).unwrap();

        // Force `publisher_list_checked` to report Failed: a failed lookup must
        // not read as "no publisher", or the release below would drop
        // ownership out from under a possibly-live publisher.
        m.db()
            .with_conn(|c| c.execute_batch("DROP TABLE publishers"))
            .unwrap();

        m.pending_ambiguous_acquires
            .lock()
            .push(("fx".into(), 1, 21, Instant::now()));
        m.reconcile_ambiguous_acquires();

        assert!(
            wait_until(Duration::from_secs(2), || m
                .pending_ambiguous_acquires
                .lock()
                .iter()
                .any(|(s, nid, at, _)| s == "fx" && *nid == 1 && *at == 21))
            .await,
            "a failed publisher lookup must keep the ambiguous acquire pending"
        );
        assert!(
            m.db()
                .stream_owner_get("fx")
                .is_some_and(|o| o.epoch == epoch),
            "the owner row must not be released on a failed lookup"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconcile_reacquires_publishers_at_a_fresh_epoch() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("iso")).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pub-iso", "iso")));

        m.reconcile_publishers_after_isolation();

        assert!(
            wait_until(Duration::from_secs(5), || m
                .db()
                .stream_owner_get("iso")
                .is_some_and(|o| o.owner_node_id == 1 && o.epoch > 0))
            .await,
            "the local publisher must be reacquired under a fresh epoch"
        );
        assert!(!m.recovery_retry_pending.load(Ordering::Acquire));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconcile_releases_the_fresh_epoch_when_the_publisher_already_closed() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        let mut hooks = n.hooks.session_hooks();
        // The publisher closed between the listing and the acquire, so no
        // connection is left to re-stamp.
        hooks.retag_stream_epoch = Arc::new(|_: &str, _: u64| false);
        m.register_session_hooks(hooks);
        m.create_stream(&stream("gone")).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pub-gone", "gone")));

        m.reconcile_publishers_after_isolation();

        assert!(
            wait_until(Duration::from_secs(5), || m
                .db()
                .stream_owner_get("gone")
                .is_none())
            .await,
            "a recovery claim without a live publisher must be released"
        );
        assert!(!m.recovery_retry_pending.load(Ordering::Acquire));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconcile_skips_streams_with_in_flight_ambiguous_acquire() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("amb2")).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pub-amb2", "amb2")));
        m.pending_ambiguous_acquires
            .lock()
            .push(("amb2".into(), 1, 0, Instant::now()));

        m.reconcile_publishers_after_isolation();
        assert!(m.recovery_retry_pending.load(Ordering::Acquire));
        assert!(
            m.db().stream_owner_get("amb2").is_none(),
            "an in-flight ambiguous acquire must not be raced by a second acquire"
        );

        m.pending_ambiguous_acquires.lock().clear();
        m.reconcile_publishers_after_isolation();
        assert!(!m.recovery_retry_pending.load(Ordering::Acquire));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pending_publisher_checks_retry_and_clear() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("chk")).unwrap();
        m.acquire_stream_owner("chk", 1, 0, 1).unwrap();
        m.pending_publisher_checks.lock().insert("chk".into());
        m.retry_pending_publisher_checks();
        assert!(!m.pending_publisher_checks.lock().contains("chk"));

        m.pending_publisher_checks.lock().insert("missing".into());
        m.retry_pending_publisher_checks();
        assert!(!m.pending_publisher_checks.lock().contains("missing"));

        // Ownership moved to another node while a local publisher is active:
        // the retry must fence it.
        m.create_stream(&stream("chk2")).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pub-chk2", "chk2")));
        m.ownership.set("chk2", 2, 5);
        m.pending_publisher_checks.lock().insert("chk2".into());
        m.retry_pending_publisher_checks();
        // The retry reaches force_unpublish_and_drain (which needs a live RTMP
        // session to fence) and settles the pending entry.
        assert!(!m.pending_publisher_checks.lock().contains("chk2"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconcile_keeps_pending_acquire_while_local_publisher_is_active() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("act")).unwrap();
        let epoch = m.acquire_stream_owner("act", 1, 0, 33).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pub-act", "act")));

        m.pending_ambiguous_acquires
            .lock()
            .push(("act".into(), 1, 33, Instant::now()));
        m.reconcile_ambiguous_acquires();

        assert!(
            wait_until(Duration::from_secs(2), || m
                .pending_ambiguous_acquires
                .lock()
                .iter()
                .any(|(s, nid, at, _)| s == "act" && *nid == 1 && *at == 33))
            .await,
            "a live local publisher must keep the ambiguous acquire pending"
        );
        assert!(
            m.db()
                .stream_owner_get("act")
                .is_some_and(|o| o.epoch == epoch),
            "the owner row must not be released while a local publisher holds the stream"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sync_ownership_prunes_timelines_for_deleted_streams() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("keep")).unwrap();

        // Local fan-out registers a timeline remapper per (app, stream).
        let frame = |s: &str| ExportedFrame {
            app: "live".into(),
            stream: s.into(),
            epoch: 1,
            frame_type: 1,
            timestamp: 0,
            hint: librtmp2::DeliveryHint::Droppable,
            payload: vec![0x17, 0x01],
        };
        m.media().fanout_local_frame(frame("keep")).await;
        m.media().fanout_local_frame(frame("gone")).await;

        // `gone` has no row in `streams`; `keep` does.
        m.sync_ownership_from_db();
        let ids = m.media().timeline_stream_ids();
        assert!(
            ids.iter().any(|s| s == "keep"),
            "a live stream's timeline must survive the prune"
        );
        assert!(
            !ids.iter().any(|s| s == "gone"),
            "a timeline whose stream row is gone must be pruned"
        );

        // A deleted stream that still has local sessions is deferred: its
        // remapper is kept (frames can still arrive) and the reset runs once
        // the sessions drain.
        n.hooks.sessions.store(1, Ordering::SeqCst);
        m.media().fanout_local_frame(frame("gone")).await;
        m.sync_ownership_from_db();
        let ids = m.media().timeline_stream_ids();
        assert!(
            ids.iter().any(|s| s == "gone"),
            "a deleted stream with live local sessions must keep its timeline"
        );
        assert!(m.pending_drain_clears.lock().contains("gone"));

        n.hooks.sessions.store(0, Ordering::SeqCst);
        m.retry_pending_drain_clears();
        let ids = m.media().timeline_stream_ids();
        assert!(
            !ids.iter().any(|s| s == "gone"),
            "the deferred reset must run once the sessions drain"
        );
        assert!(!m.pending_drain_clears.lock().contains("gone"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn drain_resume_and_admin_proofs() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;

        m.drain_node(1).await.unwrap();
        assert_eq!(m.health().local(), NodeHealthState::Draining);
        assert!(!m.admission().should_accept_new_publish());
        m.resume_node(1).await.unwrap();
        assert_eq!(m.health().local(), NodeHealthState::Ready);
        assert!(m.admission().should_accept_new_publish());

        let err = m.drain_node(99).await.unwrap_err();
        assert!(err.contains("unknown node 99"));
        assert!(m.resume_node(99).await.is_err());
        // Fall back to the Raft network table when meta has no entry.
        let dead = dead_addr();
        m.network.upsert_node(98, dead);
        assert!(m.drain_node(98).await.is_err());

        // Join proofs validate addresses and stay retryable until consumed.
        assert!(m.mint_join_proof(5, "not an addr", "127.0.0.1:1").is_err());
        assert!(m.mint_join_proof(5, "127.0.0.1:1", "not an addr").is_err());
        let proof = m
            .mint_join_proof(5, "127.0.0.1:1000", "127.0.0.1:1001")
            .unwrap();
        let payload = crate::cluster::security::join_admin_proof_payload(
            5,
            "127.0.0.1:1000",
            "127.0.0.1:1001",
        );
        assert!(m.verify_admin_proof(&proof, &payload));
        assert!(m.verify_admin_proof(&proof, &payload));
        m.consume_admin_proof(&proof);
        assert!(!m.verify_admin_proof(&proof, &payload));

        // Other admin proofs are single use.
        let admin = m.admin_action_proof("AdminDrain:1").unwrap();
        assert!(!m.verify_admin_proof(&admin, "AdminDrain:2"));
        assert!(m.verify_admin_proof(&admin, "AdminDrain:1"));
        assert!(!m.verify_admin_proof(&admin, "AdminDrain:1"));

        // Malformed proofs.
        assert!(!m.verify_admin_proof("", "AdminDrain:1"));
        assert!(!m.verify_admin_proof("no-dot", "AdminDrain:1"));
        assert!(!m.verify_admin_proof("abcd.mac", "AdminDrain:1"));
        let non_hex = format!("{}.mac", "z".repeat(32));
        assert!(!m.verify_admin_proof(&non_hex, "AdminDrain:1"));

        // An empty API token disables admin proofs entirely.
        *n.hooks.token.write() = String::new();
        let fresh = ClusterManager::mint_fresh_admin_proof(TOKEN, "AdminDrain:1");
        assert!(!m.verify_admin_proof(&fresh, "AdminDrain:1"));
        assert!(m.admin_action_proof("x").is_err());
        *n.hooks.token.write() = TOKEN.to_string();

        // Without session hooks nothing can be proven or minted.
        *m.session_hooks.lock() = None;
        assert!(!m.verify_admin_proof(&fresh, "AdminDrain:1"));
        assert!(m.mint_join_proof(5, "127.0.0.1:1", "127.0.0.1:2").is_err());
        assert!(
            m.drain_node(99)
                .await
                .unwrap_err()
                .contains("API token unavailable")
        );
        // Local leader writes do not need the token.
        m.create_stream(&stream("nohooks")).unwrap();
        m.register_session_hooks(n.hooks.session_hooks());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admin_control_messages() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        let live = stream("live1");
        m.create_stream(&live).unwrap();
        let pending = stream("pend1");
        m.create_stream(&pending).unwrap();
        m.begin_delete_stream("pend1").unwrap();
        m.create_viewer(&viewer("live1", "vlive")).unwrap();

        let ok = |msg| matches!(msg, ControlMessage::AdminOk);
        assert!(ok(m.handle_admin_control(ControlMessage::AdminDrain {
            node_id: 1,
            proof: String::new()
        })));
        assert_eq!(m.health().local(), NodeHealthState::Draining);
        assert!(ok(m.handle_admin_control(ControlMessage::AdminResume {
            node_id: 1,
            proof: String::new()
        })));
        assert_eq!(m.health().local(), NodeHealthState::Ready);
        // Admin messages addressed to another node are not handled here.
        assert!(matches!(
            m.handle_admin_control(ControlMessage::AdminDrain {
                node_id: 2,
                proof: String::new()
            }),
            ControlMessage::AdminErr { .. }
        ));
        assert!(matches!(
            m.handle_admin_control(ControlMessage::AdminRemove { node_id: 2 }),
            ControlMessage::AdminErr { message } if message.contains("DELETE")
        ));

        // Drain hints are accepted only for pending/missing streams.
        assert!(!ok(m.handle_admin_control(ControlMessage::DrainStream {
            stream_id: "live1".into()
        })));
        assert!(!n.hooks.deleted.lock().contains("live1"));
        n.hooks.deleted.lock().clear();
        assert!(ok(m.handle_admin_control(ControlMessage::DrainStream {
            stream_id: "pend1".into()
        })));
        assert!(ok(m.handle_admin_control(ControlMessage::DrainStream {
            stream_id: "gone".into()
        })));
        assert!(n.hooks.deleted.lock().contains("gone"));

        // Revoke hints are accepted only for viewers that no longer exist.
        assert!(!ok(m.handle_admin_control(ControlMessage::RevokeViewer {
            viewer_id: "vlive".into()
        })));
        assert!(ok(m.handle_admin_control(ControlMessage::RevokeViewer {
            viewer_id: "vgone".into()
        })));
        assert!(n.hooks.revoked.lock().contains_key("vgone"));

        n.hooks.sessions.store(3, Ordering::SeqCst);
        assert!(matches!(
            m.handle_admin_control(ControlMessage::SessionCountReq {
                stream_id: "live1".into()
            }),
            ControlMessage::SessionCountResp { count: 3 }
        ));
        match m.handle_admin_control(ControlMessage::TopologyReq) {
            ControlMessage::TopologyResp {
                ok,
                cluster_id,
                peers,
                ..
            } => {
                assert!(ok);
                assert_eq!(cluster_id, m.cluster_id());
                assert!(peers.iter().any(|p| p.node_id == 1));
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            m.handle_admin_control(ControlMessage::AuthFail),
            ControlMessage::AdminErr { message } if message == "unsupported admin"
        ));

        // Without hooks, markers are silently skipped and counts read as 0.
        *m.session_hooks.lock() = None;
        assert!(matches!(
            m.handle_admin_control(ControlMessage::SessionCountReq {
                stream_id: "live1".into()
            }),
            ControlMessage::SessionCountResp { count: 0 }
        ));
        m.force_unpublish_and_drain("live1");
        m.mark_stream_drain_clear("live1");
        m.apply_api_token("ignored");
        assert!(n.hooks.forced.lock().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn drain_clear_waits_for_local_sessions() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        m.create_stream(&stream("busy")).unwrap();
        // Register a timeline remapper for the stream.
        m.media()
            .fanout_local_frame(ExportedFrame {
                app: "live".into(),
                stream: "busy".into(),
                epoch: 1,
                frame_type: 1,
                timestamp: 0,
                hint: librtmp2::DeliveryHint::Droppable,
                payload: vec![0x17, 0x01],
            })
            .await;
        n.hooks.sessions.store(2, Ordering::SeqCst);
        m.begin_delete_stream("busy").unwrap();
        m.finalize_delete_stream("busy").unwrap();
        m.poll_side_effects();
        assert!(
            wait_until(Duration::from_secs(5), || m
                .pending_drain_clears
                .lock()
                .contains("busy"))
            .await
        );
        // Still has live sessions: the marker and the timeline must stay set.
        m.retry_pending_drain_clears();
        assert!(n.hooks.deleted.lock().contains("busy"));
        assert!(
            m.media().timeline_stream_ids().iter().any(|s| s == "busy"),
            "the timeline reset must be deferred while local sessions remain"
        );

        n.hooks.sessions.store(0, Ordering::SeqCst);
        m.retry_pending_drain_clears();
        assert!(!m.pending_drain_clears.lock().contains("busy"));
        assert!(!n.hooks.deleted.lock().contains("busy"));
        assert!(
            !m.media().timeline_stream_ids().iter().any(|s| s == "busy"),
            "the deferred timeline reset must run once sessions drain"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn status_metrics_and_node_listing() {
        let n = bootstrap(1, |c| c.bandwidth_max_mbps = 100.0).await;
        let m = &n.mgr;
        let s = stream("st");
        let dv = m.create_stream(&s).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pub1", "st")));
        assert!(m.db().player_try_acquire(&player("pl1", "st", &dv.id)));

        let h = m.health();
        h.note_peer(
            2,
            NodeHealthState::Ready,
            0.5,
            Some("127.0.0.1:2".into()),
            Some("127.0.0.1:3".into()),
        );
        h.note_peer(3, NodeHealthState::Isolated, 0.0, None, None);
        h.note_peer(4, NodeHealthState::Learner, 0.0, None, None);
        m.peer_session_counts.lock().insert(2, (2, 5));
        m.peer_stream_players
            .lock()
            .insert(2, HashMap::from([("st".to_string(), 4)]));
        m.peer_viewer_players
            .lock()
            .insert(2, HashMap::from([(dv.id.clone(), 3)]));

        let status = m.cluster_status_json();
        assert_eq!(status["role"], "leader");
        assert_eq!(status["quorum"], true);
        assert_eq!(status["healthy_nodes"], 3);
        assert_eq!(status["unavailable_nodes"], 1);
        assert_eq!(status["local_publishers"], 1);
        assert_eq!(status["total_publishers"], 3);
        assert_eq!(status["total_players"], 6);
        assert_eq!(status["load"]["capacity_mbps"], 100.0);
        assert_eq!(status["total_rx_mbps"], 50.0);
        assert_eq!(status["load"]["admission"], "ready");
        let block = m.health_cluster_block();
        assert_eq!(block["role"], "leader");
        assert_eq!(block["node_id"], 1);
        let agg = m.aggregate_stats_json();
        assert_eq!(agg["cluster"]["total_players"], 6);
        let metrics = m.metrics().await;
        assert!(metrics.is_leader);
        assert_eq!(metrics.voter_count, 1);
        assert_eq!(metrics.peer_count, 3);

        let nodes = m.nodes_info();
        assert_eq!(nodes.len(), 4);
        assert_eq!(nodes[0].role, "leader");
        assert!(nodes[0].voter && nodes[0].healthy);
        assert_eq!(nodes[0].publishers, 1);
        let peer = |id| nodes.iter().find(|x| x.id == id).unwrap();
        assert_eq!(peer(2).role, "learner");
        assert_eq!(peer(2).players, 5);
        assert_eq!(peer(2).rx_mbps, 50.0);
        assert_eq!(peer(2).control_addr.as_deref(), Some("127.0.0.1:2"));
        assert!(!peer(3).healthy);
        assert!(peer(4).media_addr.is_none());

        let streams = m.streams_info();
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].cluster_players, 5);
        assert!(streams[0].owner_node_id.is_none());
        assert_eq!(m.remote_stream_session_count_cached("st"), 4);
        assert_eq!(m.remote_viewer_session_count_cached(&dv.id), 3);
        // A leftover cache entry for a node the health tracker no longer knows
        // (e.g. one removed by `remove_peer`) must not keep counting.
        m.peer_stream_players
            .lock()
            .insert(42, HashMap::from([("st".to_string(), 7)]));
        m.peer_viewer_players
            .lock()
            .insert(42, HashMap::from([(dv.id.clone(), 7)]));
        assert_eq!(m.remote_stream_session_count_cached("st"), 4);
        assert_eq!(m.remote_viewer_session_count_cached(&dv.id), 3);
        m.peer_stream_players.lock().remove(&42);
        m.peer_viewer_players.lock().remove(&42);
        // No peer control addresses: live count is local-only.
        assert_eq!(m.remote_stream_session_count("st").await, 0);

        // Local unavailability is reflected in role/quorum/health fields.
        h.set_local(NodeHealthState::Isolated);
        let status = m.cluster_status_json();
        assert_eq!(status["quorum"], false);
        assert_eq!(status["unavailable_nodes"], 2);
        assert!(!m.nodes_info()[0].healthy);
        h.set_local(NodeHealthState::Draining);
        assert_eq!(m.cluster_status_json()["load"]["admission"], "draining");
        h.set_local(NodeHealthState::Ready);

        // Without cached Raft metrics everything reports as a non-leader.
        let saved = m.last_metrics.lock().take();
        h.set_local(NodeHealthState::Learner);
        let status = m.cluster_status_json();
        assert_eq!(status["role"], "learner");
        assert_eq!(m.nodes_info()[0].role, "learner");
        h.set_local(NodeHealthState::Ready);
        assert_eq!(m.cluster_status_json()["role"], "follower");
        let metrics = m.snapshot_metrics();
        assert!(!metrics.is_leader && metrics.leader_id.is_none());
        assert_eq!(m.nodes_info()[0].role, "follower");
        *m.last_metrics.lock() = saved;

        // Configured member addresses are recognised as member source IPs and
        // therefore exempt from the shared pre-auth connection budget.
        m.meta()
            .set_addrs(2, "10.0.0.2:1940".into(), "10.0.0.2:1941".into());
        assert!(m.is_member_source_ip("10.0.0.2".parse().unwrap()));
        assert!(m.is_member_source_ip("::ffff:10.0.0.2".parse().unwrap()));
        assert!(!m.is_member_source_ip("203.0.113.9".parse().unwrap()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn forged_down_heartbeat_cannot_fence_or_release_ownership() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;
        add_dead_learner(m, 2, true).await;
        assert!(
            wait_until(Duration::from_secs(5), || m.peer_in_membership(2)).await,
            "learner 2 never appeared in membership"
        );
        // A stream owned by node 2, which the leader would release once it is
        // fenced DOWN for the grace window.
        m.create_stream(&stream("ghost")).unwrap();
        raw_write(m, raw_acquire("ghost", 2)).await;
        m.poll_side_effects();
        assert_eq!(
            m.db().stream_owner_get("ghost").map(|o| o.owner_node_id),
            Some(2)
        );

        // A heartbeat claiming DOWN must not arm `down_since` or the ownership
        // release: liveness is derived locally from `last_seen`.
        m.note_peer_heartbeat(heartbeat(2, "DOWN"));
        assert_eq!(m.health().peer_state(2), Some(NodeHealthState::Ready));
        assert!(
            m.health()
                .peers_ready_for_ownership_release(Duration::ZERO)
                .is_empty(),
            "a forged DOWN heartbeat must not queue an ownership release"
        );
        assert_eq!(
            m.db().stream_owner_get("ghost").map(|o| o.owner_node_id),
            Some(2)
        );

        // ISOLATED is this node's own verdict, not the peer's: it must not
        // drop a reachable voter out of `alive_voters`.
        m.note_peer_heartbeat(heartbeat(2, "ISOLATED"));
        assert_eq!(m.health().peer_state(2), Some(NodeHealthState::Ready));
        assert_eq!(m.health().alive_voters(&[1, 2], 1), 2);

        // Benign admission states are still recorded.
        m.note_peer_heartbeat(heartbeat(2, "DRAINING"));
        assert_eq!(m.health().peer_state(2), Some(NodeHealthState::Draining));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rejoin_inside_down_grace_still_releases_previous_incarnation_owners() {
        // Long enough that the DOWN -> release grace cannot fire during the
        // test: only the rejoin's queued cleanup can release the rows.
        let n = bootstrap(1, |c| c.heartbeat = Duration::from_secs(2)).await;
        let m = &n.mgr;
        add_dead_learner(m, 2, true).await;
        assert!(wait_until(Duration::from_secs(5), || m.peer_in_membership(2)).await);

        m.create_stream(&stream("stale-owned")).unwrap();
        raw_write(m, raw_acquire("stale-owned", 2)).await;
        m.poll_side_effects();
        assert_eq!(
            m.db()
                .stream_owner_get("stale-owned")
                .map(|o| o.owner_node_id),
            Some(2)
        );

        // Fence the previous incarnation DOWN and immediately rejoin the same
        // id (reseeded replacement). The rejoin must not cancel the release.
        m.health()
            .note_peer(2, NodeHealthState::Down, 0.0, None, None);
        m.accept_join(2, dead_addr(), dead_addr(), "rejoin-proof".into())
            .await
            .expect("rejoin accepted");
        assert_eq!(m.health().peer_state(2), Some(NodeHealthState::Learner));
        assert!(
            wait_until(Duration::from_secs(5), || m
                .db()
                .stream_owner_get("stale-owned")
                .is_none())
            .await,
            "the previous incarnation's owner rows must still be released"
        );
        assert!(
            wait_until(Duration::from_secs(5), || {
                !m.pending_node_cleanups
                    .lock()
                    .iter()
                    .any(|(node, _)| *node == 2)
            })
            .await
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn node_names_and_timeout_from_the_configuration_are_used() {
        let n = bootstrap(1, |c| {
            c.node_name = Some("fra-1".into());
            c.node_timeout = Some(Duration::from_millis(1000));
        })
        .await;
        let m = &n.mgr;
        add_dead_learner(m, 5, true).await;
        assert!(wait_until(Duration::from_secs(5), || m.peer_in_membership(5)).await);
        let name_of = |id| {
            m.nodes_info()
                .into_iter()
                .find(|node| node.id == id)
                .map(|node| node.name)
        };
        assert_eq!(m.cluster_status_json()["node_name"], "fra-1");
        assert_eq!(m.health_cluster_block()["node_name"], "fra-1");
        assert_eq!(name_of(1).as_deref(), Some("fra-1"));
        assert_eq!(name_of(5).as_deref(), Some("node-5"));

        let announce = |name: Option<&str>| {
            let mut hb = heartbeat(5, "READY");
            hb.node_name = name.map(str::to_owned);
            m.note_peer_heartbeat(hb);
        };
        announce(Some("vie-5"));
        assert_eq!(name_of(5).as_deref(), Some("vie-5"));
        // A name that is not fit for display falls back to the node id.
        announce(Some("bad\nname"));
        assert_eq!(name_of(5).as_deref(), Some("node-5"));

        // Silent for longer than the 1 s timeout (2 s without the setting).
        announce(None);
        let seen = Instant::now();
        assert!(
            wait_until(Duration::from_secs(5), || {
                m.health().peer_state(5) == Some(NodeHealthState::Down)
            })
            .await
        );
        let after = seen.elapsed();
        assert!(
            (Duration::from_millis(950)..Duration::from_millis(1900)).contains(&after),
            "DOWN after {after:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn media_replicas_subscriptions_and_remote_queries() {
        let n = bootstrap(1, |c| c.media_replicas = 1).await;
        let m = &n.mgr;
        add_dead_learner(m, 5, true).await;
        add_dead_learner(m, 6, true).await;
        add_dead_learner(m, 7, false).await;

        let s = stream("rep");
        let dv = m.create_stream(&s).unwrap();
        assert!(m.db().player_try_acquire(&player("pl", "rep", &dv.id)));
        assert!(m.db().publisher_try_acquire(&publisher("pb", "rep")));

        // Owned by a remote peer: this node is the deterministic standby.
        raw_write(m, raw_acquire("rep", 5)).await;
        m.poll_side_effects();
        m.health()
            .note_peer(5, NodeHealthState::Ready, 0.0, None, None);
        assert_eq!(m.standby_candidates(Some(5), &[]), vec![1]);
        assert_eq!(m.standby_candidates(None, &[1]), vec![5]);
        m.reconcile_media_replicas();
        assert_eq!(
            m.standby_subs
                .lock()
                .get(&("live".to_string(), "rep".to_string())),
            Some(&5)
        );
        let info = m.streams_info();
        assert_eq!(info[0].owner_node_id, Some(5));
        assert_eq!(info[0].standby_nodes, vec![1]);

        // Ownership moved away from this node while a local publisher is live.
        assert!(
            wait_until(Duration::from_secs(5), || n
                .hooks
                .forced
                .lock()
                .iter()
                .any(|s| s == "rep"))
            .await
        );

        // Remote-owner helpers against unreachable peers degrade gracefully.
        m.notify_play_subscription("player-1", "live", "rep");
        m.notify_play_unsubscribe("player-1", "live", "rep");
        assert!(m.proxy_stream_stats("rep").await.is_none());
        m.peer_stream_players
            .lock()
            .insert(5, HashMap::from([("rep".to_string(), 2)]));
        // The cached fallback is only used while the peer's heartbeat report
        // is fresh (peer 5 never actually answers, so the health loop would
        // fence it DOWN after the miss limit).
        m.health()
            .note_peer(5, NodeHealthState::Ready, 0.0, None, None);
        assert_eq!(m.remote_stream_session_count("rep").await, 2);
        // A fenced peer's cache is stale forever: it must neither be dialed
        // nor counted, or a delete drain would wait on it until it times out.
        m.health()
            .note_peer(5, NodeHealthState::Down, 0.0, None, None);
        assert_eq!(m.remote_stream_session_count("rep").await, 0);
        m.health()
            .note_peer(5, NodeHealthState::Ready, 0.0, None, None);
        m.broadcast_drain_stream("rep").await;
        assert!(n.hooks.deleted.lock().contains("rep"));
        m.broadcast_revoke_viewer("vx").await;
        assert!(n.hooks.revoked.lock().contains_key("vx"));

        // Owner changes 5 -> 6 through replicated applies: the tracker sync
        // unsubscribes from the old owner; the standby sub moves too.
        raw_write(
            m,
            ClusterCommand::ReleaseOwnersForNode {
                node_id: 5,
                max_epoch: u64::MAX,
            },
        )
        .await;
        raw_write(m, raw_acquire("rep", 6)).await;
        m.poll_side_effects();
        assert!(
            wait_until(Duration::from_secs(5), || m
                .ownership()
                .get("rep")
                .map(|(n, _)| n)
                == Some(6))
            .await
        );
        m.health()
            .note_peer(6, NodeHealthState::Ready, 0.0, None, None);
        m.reconcile_media_replicas();
        assert_eq!(
            m.standby_subs
                .lock()
                .get(&("live".to_string(), "rep".to_string())),
            Some(&6)
        );
        // Owner without a known media address: nothing to subscribe to.
        m.release_owners_for_node(6).unwrap();
        m.acquire_stream_owner("rep", 7, 0, 3).unwrap();
        m.reconcile_media_replicas();
        m.notify_play_subscription("player-1", "live", "rep");
        assert!(m.proxy_stream_stats("rep").await.is_none());
        // No owner at all: the standby subscription is dropped.
        m.release_owners_for_node(7).unwrap();
        m.reconcile_media_replicas();
        assert!(m.standby_subs.lock().is_empty());
        m.notify_play_subscription("player-1", "live", "rep");
        m.notify_play_unsubscribe("player-1", "live", "rep");
        assert!(m.proxy_stream_stats("rep").await.is_none());

        // Owned locally: stats are served in-process.
        m.acquire_stream_owner("rep", 1, 0, 4).unwrap();
        let (body, guard) = m.proxy_stream_stats("rep").await.unwrap();
        assert!(guard.is_none());
        assert_eq!(body["owner_node_id"], 1);
        m.notify_play_subscription("player-1", "live", "rep");
        m.notify_play_unsubscribe("player-1", "live", "rep");

        // Inbound subscribe authorization.
        assert!(!m.authorize_inbound_media_subscribe(1, "live", "rep").await);
        assert!(!m.authorize_inbound_media_subscribe(42, "live", "rep").await);
        assert!(
            !m.authorize_inbound_media_subscribe(5, "live", "nostream")
                .await
        );
        m.health()
            .note_peer(5, NodeHealthState::Ready, 0.0, None, None);
        // Peer 5 is the standby replica for streams this node owns.
        assert!(m.authorize_inbound_media_subscribe(5, "live", "rep").await);
        // Peer 6 is not a standby; its session-count RPC fails -> refused.
        assert!(!m.authorize_inbound_media_subscribe(6, "live", "rep").await);
        // ... and it is reported as a transient failure, not a verdict.
        assert_eq!(
            m.inbound_media_subscribe_verdict(6, "live", "rep").await,
            crate::cluster::media::InboundSubscribeVerdict::Transient
        );
        // Peer 7 has no known control address.
        m.health()
            .note_peer(5, NodeHealthState::Down, 0.0, None, None);
        m.health()
            .note_peer(6, NodeHealthState::Down, 0.0, None, None);
        assert!(!m.authorize_inbound_media_subscribe(7, "live", "rep").await);
        assert_eq!(
            m.inbound_media_subscribe_verdict(7, "live", "rep").await,
            crate::cluster::media::InboundSubscribeVerdict::Transient
        );
        m.release_owners_for_node(1).unwrap();
        m.acquire_stream_owner("rep", 5, 0, 5).unwrap();
        assert!(!m.authorize_inbound_media_subscribe(5, "live", "rep").await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn standby_subscribe_send_failure_clears_optimistic_entry() {
        use crate::cluster::media::protocol::MediaMessage;

        let n = bootstrap(1, |c| c.media_replicas = 1).await;
        let m = &n.mgr;
        let s = stream("subfail");
        m.create_stream(&s).unwrap();

        // Peer exists with a saturated outbound queue *before* reconcile so
        // subscribe_remote is not fresh and the sole Subscribe try_send fails.
        let ctrl = dead_addr();
        let media = dead_addr();
        m.raft()
            .add_learner(5, BasicNode { addr: ctrl.clone() }, false)
            .await
            .expect("add learner");
        m.media()
            .connect_peer(5, &media)
            .await
            .expect("pre-connect media peer");
        {
            let peer = m
                .media()
                .peers
                .lock()
                .get(&5)
                .cloned()
                .expect("peer after connect");
            while peer.try_send(MediaMessage::AuthOk).is_ok() {}
        }
        m.meta().set_addrs(5, ctrl, media);
        m.health()
            .note_peer(5, NodeHealthState::Ready, 0.0, None, None);

        raw_write(m, raw_acquire("subfail", 5)).await;
        m.poll_side_effects();
        m.standby_subs.lock().clear();
        m.reconcile_media_replicas();

        assert!(
            wait_until(Duration::from_secs(5), || {
                !m.standby_subs
                    .lock()
                    .contains_key(&("live".to_string(), "subfail".to_string()))
            })
            .await,
            "failed sole Subscribe must drop optimistic standby_subs entry"
        );

        // Newer reconcile replaced the owner before the failure task ran:
        // clear only when the entry still names the owner we tried.
        {
            let peer = m
                .media()
                .peers
                .lock()
                .get(&5)
                .cloned()
                .expect("peer still present");
            while peer.try_send(MediaMessage::AuthOk).is_ok() {}
        }
        m.reconcile_media_replicas();
        m.standby_subs
            .lock()
            .insert(("live".to_string(), "subfail".to_string()), 6);
        assert!(
            wait_until(Duration::from_secs(2), || {
                m.standby_subs
                    .lock()
                    .get(&("live".to_string(), "subfail".to_string()))
                    == Some(&6)
            })
            .await,
            "standby clear must not wipe an entry that already moved to another owner"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn topology_pruning_promotion_and_eviction() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;

        // Unknown (non-member) nodes are pruned from every topology cache.
        // Insert the cached count before the address: the background health
        // loop prunes only nodes that are in `meta`, so this order cannot
        // leave the count behind if the loop runs between the two inserts.
        m.peer_session_counts.lock().insert(42, (1, 1));
        m.meta().set_addrs(42, dead_addr(), dead_addr());
        m.prune_topology_to_membership();
        // A background prune may have removed the address first and be
        // between the two cache removals; wait for both to be gone.
        assert!(
            wait_until(Duration::from_secs(1), || {
                m.meta().get(42).is_none() && !m.peer_session_counts.lock().contains_key(&42)
            })
            .await
        );

        // A local Learner that is already a voter is reconciled to Ready.
        m.health().set_local(NodeHealthState::Learner);
        m.prune_topology_to_membership();
        assert_eq!(m.health().local(), NodeHealthState::Ready);

        // Membership that no longer contains this node forces it out.
        m.create_stream(&stream("evict")).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("pe", "evict")));
        let mut fake = m.last_metrics.lock().clone().expect("metrics cached");
        fake.membership_config = Arc::new(openraft::StoredMembership::new(
            None,
            openraft::Membership::new_with_defaults(vec![BTreeSet::from([7u64])], [7u64]),
        ));
        *m.last_metrics.lock() = Some(fake);
        m.prune_topology_to_membership();
        assert!(!m.admission().should_accept_new_publish());
        assert!(n.hooks.forced.lock().iter().any(|s| s == "evict"));
        assert!(matches!(
            m.health().local(),
            NodeHealthState::Leaving | NodeHealthState::Isolated
        ));

        // Empty membership is ignored.
        let mut empty = m.last_metrics.lock().clone().unwrap();
        empty.membership_config = Arc::new(openraft::StoredMembership::default());
        // The background refresh can put the real membership back between
        // these steps, which prunes the address: try again then.
        assert!(
            wait_until(Duration::from_secs(1), || {
                *m.last_metrics.lock() = Some(empty.clone());
                m.meta().set_addrs(43, dead_addr(), dead_addr());
                m.prune_topology_to_membership();
                m.meta().get(43).is_some()
            })
            .await
        );

        // Topology recovery with no peers is a no-op.
        m.meta().remove(43);
        m.recover_missing_media_addrs().await;
    }

    /// Nodes 2 and 3 join through node 1, so node 2 hears nothing of node 3's
    /// addresses, neither in its own join nor from a plaintext heartbeat.
    /// The first cluster test of a ThreadSanitizer run stalls for some ten
    /// seconds while the sanitizer loads its symbols, longer than a join may
    /// take; tests run by name, so this one must not come first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn learns_the_addresses_of_members_that_joined_later() {
        let n1 = bootstrap(1, |_| {}).await;
        let n2 = join(&n1, 2, n1.mgr.config.advertise_control()).await;
        let n3 = join(&n1, 3, n1.mgr.config.advertise_control()).await;
        let expected = (
            n3.mgr.config.advertise_control(),
            n3.mgr.config.advertise_media(),
        );
        assert!(
            wait_until(Duration::from_secs(10), || n2.mgr.meta().get(3).as_ref()
                == Some(&expected))
            .await
        );
        assert!(n2.mgr.members_without_addrs().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn prune_keeps_a_peer_recorded_after_the_membership_snapshot() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;

        // A join this node already committed on the leader records the peer's
        // addresses immediately, while the cached membership snapshot can
        // still predate that join. The prune must not drop them for good.
        m.meta().set_addrs(9, dead_addr(), dead_addr());
        m.joins_awaiting_membership
            .lock()
            .insert(9, std::time::Instant::now());
        m.prune_topology_to_membership();
        assert!(
            m.meta().get(9).is_some(),
            "a joined peer must survive until a membership snapshot lists it"
        );
        assert!(m.joins_awaiting_membership.lock().contains_key(&9));

        // A snapshot that includes the peer ends the hold. A later snapshot
        // that no longer lists it may prune.
        let mut included = m.last_metrics.lock().clone().expect("metrics cached");
        included.membership_config = Arc::new(openraft::StoredMembership::new(
            None,
            openraft::Membership::new_with_defaults(
                vec![BTreeSet::from([m.config.node_id, 9u64])],
                [m.config.node_id, 9u64],
            ),
        ));
        *m.last_metrics.lock() = Some(included);
        m.prune_topology_to_membership();
        assert!(!m.joins_awaiting_membership.lock().contains_key(&9));
        assert!(m.meta().get(9).is_some());

        let mut without = m.last_metrics.lock().clone().unwrap();
        without.membership_config = Arc::new(openraft::StoredMembership::new(
            None,
            openraft::Membership::new_with_defaults(
                vec![BTreeSet::from([m.config.node_id])],
                [m.config.node_id],
            ),
        ));
        *m.last_metrics.lock() = Some(without);
        m.prune_topology_to_membership();
        assert!(m.meta().get(9).is_none());

        m.meta().set_addrs(8, dead_addr(), dead_addr());
        m.joins_awaiting_membership.lock().insert(
            8,
            std::time::Instant::now()
                .checked_sub(super::JOIN_MEMBERSHIP_HOLD + std::time::Duration::from_secs(1))
                .expect("test instant"),
        );
        m.prune_topology_to_membership();
        assert!(
            m.meta().get(8).is_none(),
            "an expired join hold must not keep a peer that membership never listed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn api_token_queued_before_hooks_is_applied_on_register() {
        let n = bootstrap(1, |_| {}).await;
        let m = &n.mgr;

        m.apply_api_token("live-token");
        assert_eq!(n.hooks.token.read().as_str(), "live-token");
        assert!(m.pending_api_token.lock().is_none());

        *m.session_hooks.lock() = None;
        m.apply_api_token("");
        assert_eq!(m.pending_api_token.lock().as_deref(), Some(""));

        let hooks = n.hooks.session_hooks();
        *hooks.api_token.write() = "stale".into();
        m.register_session_hooks(hooks);
        assert_eq!(n.hooks.token.read().as_str(), "");
        assert!(m.pending_api_token.lock().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn health_loop_recovers_quorum_and_releases_down_owners() {
        let n = bootstrap(1, |c| {
            c.bandwidth_interface = "lo".into();
            c.bandwidth_max_mbps = 10_000.0;
        })
        .await;
        let m = &n.mgr;
        m.create_stream(&stream("iso")).unwrap();
        m.create_stream(&stream("taken")).unwrap();
        m.create_stream(&stream("down")).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("p-iso", "iso")));
        m.acquire_stream_owner("taken", 99, 0, 1).unwrap();
        assert!(m.db().publisher_try_acquire(&publisher("p-taken", "taken")));

        // Quorum "restored" after isolation: reacquire local publishers'
        // streams, force off the one another node already owns.
        m.health().set_local(NodeHealthState::Isolated);
        assert!(
            wait_until(Duration::from_secs(5), || m.health().local()
                == NodeHealthState::Ready)
            .await
        );
        assert!(
            wait_until(Duration::from_secs(5), || m
                .db()
                .stream_owner_get("iso")
                .map(|o| o.owner_node_id)
                == Some(1))
            .await
        );
        assert!(
            wait_until(Duration::from_secs(5), || n
                .hooks
                .forced
                .lock()
                .iter()
                .any(|s| s == "taken"))
            .await
        );

        // Pending cleanup for a removed node is retried by the leader loop.
        m.pending_node_cleanups.lock().insert((77, u64::MAX));
        assert!(
            wait_until(Duration::from_secs(5), || m
                .pending_node_cleanups
                .lock()
                .is_empty())
            .await
        );

        // A peer that stops heart-beating is marked DOWN and, after the grace
        // period, its stream ownership is released by the leader.
        m.acquire_stream_owner("down", 55, 0, 1).unwrap();
        m.health()
            .note_peer(55, NodeHealthState::Ready, 0.0, None, None);
        m.peer_session_counts.lock().insert(55, (1, 1));
        assert!(
            wait_until(Duration::from_secs(10), || m
                .db()
                .stream_owner_get("down")
                .is_none())
            .await
        );
        assert!(
            wait_until(Duration::from_secs(2), || !m
                .peer_session_counts
                .lock()
                .contains_key(&55))
            .await
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn health_loop_tolerates_bandwidth_probe_errors() {
        let n = bootstrap(1, |c| {
            c.bandwidth_interface = "no-such-iface0".into();
            c.bandwidth_max_mbps = 1000.0;
        })
        .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(n.mgr.health().local(), NodeHealthState::Ready);
        assert_eq!(n.mgr.admission().current_load(), 0.0);
        n.mgr.shutdown_blocking();
        assert_eq!(n.mgr.health().local(), NodeHealthState::Leaving);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn follower_forwarding_admin_and_membership() {
        let n1 = bootstrap(1, |_| {}).await;
        let n2 = join(&n1, 2, n1.mgr.config.advertise_control()).await;
        assert!(
            wait_until(Duration::from_secs(10), || n1
                .mgr
                .snapshot_metrics()
                .learner_count
                == 1)
            .await
        );
        // Joining through a follower forwards the join to the leader.
        let n3 = join(&n1, 3, n2.mgr.config.advertise_control()).await;
        assert!(
            wait_until(Duration::from_secs(10), || n1
                .mgr
                .snapshot_metrics()
                .learner_count
                == 2)
            .await
        );
        // The leader's metric reflects its own applied config; n2 only learns
        // the new member through replication, which trails it. Wait for n2's
        // own membership view instead of asserting it straight away, or the
        // test fails whenever the replication lands after this line.
        assert!(wait_until(Duration::from_secs(10), || n2.mgr.meta().get(3).is_some()).await);

        // Membership changes proposed on non-leaders are forwarded.
        promote(&n2.mgr, 2).await;
        promote(&n3.mgr, 3).await;
        assert!(
            wait_until(Duration::from_secs(10), || n1
                .mgr
                .snapshot_metrics()
                .voter_count
                == 3)
            .await
        );
        assert!(
            wait_until(Duration::from_secs(10), || n2.mgr.health().local()
                == NodeHealthState::Ready)
            .await
        );

        // Durable writes from a follower are forwarded with an admin proof.
        let s = stream("fw");
        n2.mgr.create_stream(&s).unwrap();
        assert!(
            wait_until(Duration::from_secs(5), || matches!(
                n3.mgr.db().stream_get("fw"),
                DbLookup::Ok(_)
            ))
            .await
        );
        *n2.mgr.session_hooks.lock() = None;
        assert!(matches!(
            n2.mgr.set_api_token("t2"),
            Err(CoordError::Cluster(msg)) if msg.contains("API token unavailable")
        ));
        n2.mgr.register_session_hooks(n2.hooks.session_hooks());

        // Remote drain / resume through the control plane.
        n1.mgr.drain_node(3).await.unwrap();
        assert_eq!(n3.mgr.health().local(), NodeHealthState::Draining);
        n1.mgr.resume_node(3).await.unwrap();
        assert_eq!(n3.mgr.health().local(), NodeHealthState::Ready);

        // Heartbeats carry per-stream session counts to peers.
        n1.mgr.acquire_stream_owner("fw", 1, 0, 1).unwrap();
        n2.hooks.sessions.store(2, Ordering::SeqCst);
        n3.hooks.sessions.store(2, Ordering::SeqCst);
        assert_eq!(n1.mgr.remote_stream_session_count("fw").await, 4);
        assert!(
            n1.mgr
                .authorize_inbound_media_subscribe(2, "live", "fw")
                .await
        );
        n2.hooks.sessions.store(0, Ordering::SeqCst);
        assert!(
            !n1.mgr
                .authorize_inbound_media_subscribe(2, "live", "fw")
                .await
        );
        n3.hooks.sessions.store(0, Ordering::SeqCst);

        // Stats for a stream owned elsewhere are proxied from the owner.
        assert!(
            wait_until(Duration::from_secs(5), || n2
                .mgr
                .db()
                .stream_owner_get("fw")
                .is_some())
            .await
        );
        let (body, _guard) = n2.mgr.proxy_stream_stats("fw").await.unwrap();
        assert_eq!(body["owner_node_id"], 1);
        n2.mgr.notify_play_subscription("player-1", "live", "fw");
        n2.mgr.notify_play_unsubscribe("player-1", "live", "fw");

        // Best-effort drain / revoke broadcasts reach peers whose DB agrees.
        n1.mgr.begin_delete_stream("fw").unwrap();
        n1.mgr.broadcast_drain_stream("fw").await;
        assert!(
            wait_until(Duration::from_secs(5), || n3
                .hooks
                .deleted
                .lock()
                .contains("fw"))
            .await
        );
        n1.mgr.broadcast_revoke_viewer("never-existed").await;
        assert!(
            wait_until(Duration::from_secs(5), || n3
                .hooks
                .revoked
                .lock()
                .contains_key("never-existed"))
            .await
        );

        // Nodes list shows the full voter set with heartbeat-learned addresses.
        assert!(wait_until(Duration::from_secs(5), || n1.mgr.nodes_info().len() == 3).await);
        let nodes = n1.mgr.nodes_info();
        assert!(nodes.iter().all(|x| x.voter));
        assert_eq!(n2.mgr.nodes_info()[0].role, "follower");
        assert!(
            n2.mgr
                .nodes_info()
                .iter()
                .any(|x| x.id == 1 && x.role == "leader")
        );

        // Rejoining under an active member's id is refused.
        let n3_ctrl = n3.mgr.config.advertise_control();
        let n3_media = n3.mgr.config.advertise_media();
        let err = n1
            .mgr
            .accept_join(3, n3_ctrl.clone(), n3_media.clone(), String::new())
            .await
            .unwrap_err();
        assert!(err.contains("already an active cluster member"));
        assert!(
            n1.mgr
                .accept_join(9, "bad addr".into(), n3_media.clone(), String::new())
                .await
                .is_err()
        );
        assert!(
            n1.mgr
                .accept_join(9, n3_ctrl.clone(), "bad addr".into(), String::new())
                .await
                .is_err()
        );
        // Once fenced DOWN, the same id may re-register its address.
        n1.mgr
            .health()
            .note_peer(3, NodeHealthState::Down, 0.0, None, None);
        let (cid, peers) = n1
            .mgr
            .accept_join(3, n3_ctrl.clone(), n3_media.clone(), "rejoin-proof".into())
            .await
            .unwrap();
        assert_eq!(cid, n1.mgr.cluster_id());
        assert!(peers.iter().any(|p| p.node_id == 3));
        // On a follower the rejoin is forwarded to the leader (which still
        // sees node 3 as alive and refuses it).
        n2.mgr
            .health()
            .note_peer(3, NodeHealthState::Down, 0.0, None, None);
        let proof = n1.mgr.mint_join_proof(3, &n3_ctrl, &n3_media).unwrap();
        n1.mgr
            .health()
            .note_peer(3, NodeHealthState::Ready, 0.0, None, None);
        assert!(
            n2.mgr
                .accept_join(3, n3_ctrl, n3_media, proof)
                .await
                .is_err()
        );

        // Remove node 3; every remaining member prunes it from its caches.
        // Seed every per-peer cache for node 3 so the removal must clear them:
        // they are keyed by node id only and would otherwise outlive the
        // removed node (and keep counting against session limits).
        n1.mgr.peer_session_counts.lock().insert(3, (2, 4));
        n1.mgr
            .peer_stream_players
            .lock()
            .insert(3, HashMap::from([("stale".to_string(), 4)]));
        n1.mgr
            .peer_viewer_players
            .lock()
            .insert(3, HashMap::from([("vw-stale".to_string(), 4)]));
        n1.mgr
            .rejected_peer_addrs
            .lock()
            .insert((3, 0), "bad-addr".into());
        n1.mgr.remove_peer(3).await.unwrap();
        assert!(n1.mgr.meta().get(3).is_none());
        assert!(n1.mgr.pending_node_cleanups.lock().is_empty());
        // A later heartbeat can re-populate zeroed/empty entries while the
        // membership view catches up, but the seeded stale values must be gone.
        assert!(
            n1.mgr
                .peer_session_counts
                .lock()
                .get(&3)
                .is_none_or(|c| *c == (0, 0)),
            "removed node's publisher/player counts must be dropped"
        );
        assert!(
            n1.mgr
                .peer_stream_players
                .lock()
                .get(&3)
                .is_none_or(|m| m.is_empty())
        );
        assert!(
            n1.mgr
                .peer_viewer_players
                .lock()
                .get(&3)
                .is_none_or(|m| m.is_empty())
        );
        assert!(!n1.mgr.rejected_peer_addrs.lock().contains_key(&(3, 0)));
        assert_eq!(n1.mgr.remote_stream_session_count_cached("stale"), 0);
        assert_eq!(n1.mgr.remote_viewer_session_count_cached("vw-stale"), 0);
        assert!(wait_until(Duration::from_secs(10), || n2.mgr.meta().get(3).is_none()).await);

        // Losing the only other voter drops the leader into ISOLATED.
        // (`shutdown` leaves the heartbeat loop running until process exit,
        // so also forget the leader's address to make node 2 go silent.)
        n2.mgr.shutdown().await;
        n2.mgr.meta().remove(1);
        assert!(
            wait_until(Duration::from_secs(15), || n1.mgr.health().local()
                == NodeHealthState::Isolated)
            .await
        );
        assert_eq!(n1.mgr.cluster_status_json()["quorum"], false);
        // Writes can no longer commit and time out.
        assert!(matches!(
            n1.mgr.set_api_token("no-quorum"),
            Err(CoordError::Cluster(_))
        ));
        n3.mgr.shutdown_blocking();
    }

    /// A follower that starts with `stream_owners` rows naming itself cannot
    /// forward the release yet (`ClusterManager::start` runs before
    /// `register_session_hooks` supplies the admin proof token), so the
    /// release must be queued and retried by the health loop -- a follower,
    /// not only the leader, has to run that retry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn joining_follower_releases_stale_ownership_via_pending_cleanup() {
        let n1 = bootstrap(1, |_| {}).await;

        // A node whose DB still names itself owner of a stream from a
        // previous (non-clustered) run, joining the cluster fresh. Only the
        // ownership row is seeded: a `streams` row would trip the join's
        // populated-DB reseed guard.
        let dir2 = Arc::new(TempDir::new().unwrap());
        let db_path = dir2.path().join("n2.db");
        {
            let db = Db::open(db_path.to_str().unwrap()).unwrap();
            db.with_conn(|c| {
                // FK checks off for the dangling stream_id: a real `streams`
                // row would trip the join's populated-DB reseed guard.
                c.execute_batch(
                    "PRAGMA foreign_keys=OFF; \
                     INSERT INTO stream_owners(stream_id, owner_node_id, epoch, acquired_at) \
                     VALUES ('stale', 2, 1, 1); \
                     PRAGMA foreign_keys=ON;",
                )
                .unwrap();
            });
        }
        let mut cfg = node_cfg(2, false, Some(n1.mgr.config.advertise_control()));
        cfg.join_proof = n1
            .mgr
            .mint_join_proof(2, &cfg.bind, &cfg.media_bind)
            .expect("mint join proof");
        let db = Arc::new(Db::open(db_path.to_str().unwrap()).unwrap());
        let mgr = ClusterManager::start(cfg, db, tokio::runtime::Handle::current())
            .await
            .expect("start joining node");

        // Without hooks the startup release must have failed and queued the
        // row instead of stranding it.
        assert!(
            mgr.db().stream_owner_get("stale").is_some(),
            "startup release cannot succeed without the admin proof token"
        );
        assert!(
            mgr.pending_stream_cleanups
                .lock()
                .contains(&("stale".to_string(), 1))
        );

        let hooks = Hooks::new();
        mgr.register_session_hooks(hooks.session_hooks());
        assert!(
            wait_until(Duration::from_secs(10), || mgr
                .db()
                .stream_owner_get("stale")
                .is_none())
            .await,
            "the queued stale-owner release must run once the api token is available"
        );
        assert!(
            wait_until(Duration::from_secs(10), || mgr
                .pending_stream_cleanups
                .lock()
                .is_empty())
            .await
        );
    }

    /// A failed ownership read must leave the tracker untouched instead of
    /// hydrating from an empty list (which stamps every export with epoch 0).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ownership_refresh_failure_keeps_existing_entries() {
        let dir = Arc::new(TempDir::new().unwrap());
        let node = start_in(node_cfg(1, true, None), Arc::clone(&dir)).await;
        let m = &node.mgr;
        m.health().set_local(NodeHealthState::Ready);

        let s = stream("keep");
        m.create_stream(&s).unwrap();
        let epoch = m.acquire_stream_owner("keep", 1, 0, 1).unwrap();
        assert_eq!(m.ownership().get("keep"), Some((1, epoch)));

        m.db()
            .with_conn(|c| c.execute("DROP TABLE stream_owners", []))
            .unwrap();

        let err = m.release_owners_for_node(1).unwrap_err();
        assert!(matches!(err, CoordError::Cluster(_)), "{err:?}");
        assert_eq!(
            m.ownership().get("keep"),
            Some((1, epoch)),
            "a failed read must not wipe the tracker"
        );
    }

    /// A deferred stale-owner cleanup must not delete a stream this node
    /// re-acquired after restart: the queued release is epoch-fenced, so the
    /// fresh row (newer epoch) survives the late retry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pending_stream_cleanup_is_epoch_fenced() {
        let n1 = bootstrap(1, |_| {}).await;

        let dir2 = Arc::new(TempDir::new().unwrap());
        let db_path = dir2.path().join("n2.db");
        {
            let db = Db::open(db_path.to_str().unwrap()).unwrap();
            db.with_conn(|c| {
                c.execute_batch(
                    "PRAGMA foreign_keys=OFF; \
                     INSERT INTO stream_owners(stream_id, owner_node_id, epoch, acquired_at) \
                     VALUES ('live', 2, 1, 1); \
                     PRAGMA foreign_keys=ON;",
                )
                .unwrap();
            });
        }
        let mut cfg = node_cfg(2, false, Some(n1.mgr.config.advertise_control()));
        cfg.join_proof = n1
            .mgr
            .mint_join_proof(2, &cfg.bind, &cfg.media_bind)
            .expect("mint join proof");
        let db = Arc::new(Db::open(db_path.to_str().unwrap()).unwrap());
        let mgr = ClusterManager::start(cfg, db, tokio::runtime::Handle::current())
            .await
            .expect("start joining node");
        assert!(
            mgr.pending_stream_cleanups
                .lock()
                .contains(&("live".to_string(), 1))
        );

        // Simulate a fresh acquisition of the same stream after the restart:
        // the row now carries a newer epoch, so the queued stale release
        // (epoch 1) must become an idempotent no-op.
        mgr.db().with_conn(|c| {
            c.execute(
                "UPDATE stream_owners SET epoch=2 WHERE stream_id='live'",
                [],
            )
            .unwrap();
        });

        let hooks = Hooks::new();
        mgr.register_session_hooks(hooks.session_hooks());
        assert!(
            wait_until(Duration::from_secs(10), || mgr
                .pending_stream_cleanups
                .lock()
                .is_empty())
            .await
        );
        let row = mgr
            .db()
            .stream_owner_get("live")
            .expect("fresh row must survive the stale cleanup");
        assert_eq!(row.epoch, 2);

        n1.mgr.shutdown_blocking();
        mgr.shutdown_blocking();
    }

    /// The deferred stale-owner drain is bounded so a slow quorum cannot block
    /// startup or the heartbeat loop for `rows * 2s`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pending_stream_cleanup_drains_in_bounded_batches() {
        let n = bootstrap(1, |_| {}).await;
        // Keep the heartbeat loop from spawning its own drain while the test
        // drives the batches, otherwise a concurrent tick removes a batch
        // between the counting asserts.
        n.mgr
            .pending_cleanup_drain_running
            .store(true, Ordering::Release);
        let total = PENDING_STREAM_CLEANUP_BATCH * 2 + 1;
        {
            let mut queued = n.mgr.pending_stream_cleanups.lock();
            for i in 0..total {
                queued.insert((format!("stale-{i}"), 1));
            }
        }

        n.mgr.retry_pending_stream_cleanups();
        assert_eq!(
            n.mgr.pending_stream_cleanups.lock().len(),
            total - PENDING_STREAM_CLEANUP_BATCH,
        );
        n.mgr.retry_pending_stream_cleanups();
        n.mgr.retry_pending_stream_cleanups();
        assert!(n.mgr.pending_stream_cleanups.lock().is_empty());
        n.mgr
            .pending_cleanup_drain_running
            .store(false, Ordering::Release);
        n.mgr.shutdown_blocking();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn restart_resumes_existing_membership() {
        let n1 = bootstrap(1, |_| {}).await;
        let n2 = join(&n1, 2, n1.mgr.config.advertise_control()).await;
        promote(&n1.mgr, 2).await;
        assert!(
            wait_until(Duration::from_secs(10), || n2.mgr.db().raft_has_state()
                && n2
                    .mgr
                    .state_machine
                    .last_membership()
                    .membership()
                    .voter_ids()
                    .count()
                    == 2)
            .await
        );

        // Restart node 2 (same DB, new ports) with CLUSTER_JOIN still set:
        // it resumes instead of re-joining and refreshes topology.
        n2.mgr.shutdown().await;
        let dir2 = Arc::clone(&n2._dir);
        let join_addr = n1.mgr.config.advertise_control();
        let r2 = start_in(node_cfg(2, false, Some(join_addr)), Arc::clone(&dir2)).await;
        assert_eq!(r2.db_path, n2.db_path);
        assert_eq!(r2.mgr.health().local(), NodeHealthState::Ready);
        assert!(
            r2.mgr
                .meta()
                .get(1)
                .is_some_and(|(_, media)| !media.is_empty())
        );

        // Unreachable join address: falls back to persisted members.
        r2.mgr.shutdown().await;
        let r2b = start_in(node_cfg(2, false, Some(dead_addr())), Arc::clone(&dir2)).await;
        assert!(
            r2b.mgr
                .meta()
                .get(1)
                .is_some_and(|(_, media)| !media.is_empty())
        );
        r2b.mgr.shutdown().await;

        // Restart the bootstrap node: it resumes and finishes an interrupted
        // seed marker without re-initializing Raft.
        n1.mgr.shutdown().await;
        n1.mgr.db().with_conn(|c| {
            c.execute(
                "DELETE FROM settings WHERE key=?",
                [BOOTSTRAP_SEEDED_SETTING],
            )
            .unwrap();
        });
        let cid = n1.mgr.cluster_id();
        let r1 = start_in(node_cfg(1, true, None), Arc::clone(&n1._dir)).await;
        assert_eq!(r1.mgr.health().local(), NodeHealthState::Ready);
        assert_eq!(r1.mgr.cluster_id(), cid);
        assert_eq!(
            r1.mgr.db().setting_get(BOOTSTRAP_SEEDED_SETTING).as_deref(),
            Some("1")
        );
        // Peer 2 was restored from membership (control address only).
        assert!(r1.mgr.meta().get(2).is_some());
    }
}
