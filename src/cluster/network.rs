//! Length-prefixed JSON framing over TCP (optional mTLS) for Raft RPC + admin/join.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use openraft::BasicNode;
use openraft::error::{NetworkError, RPCError, RemoteError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{AppendEntriesRequest, VoteRequest, VoteResponse};
use openraft_legacy::network_v1::{
    Adapter, AppendEntriesResponse, ChunkedSnapshotReceiver, InstallSnapshotError,
    InstallSnapshotRequest, InstallSnapshotResponse, RaftNetwork,
};
use parking_lot::RwLock;
use rustls::{ClientConfig, ServerConfig};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::cluster::config::default_peer_timeout;
use crate::cluster::raft::{NodeId, Raft, TypeConfig, typ};
use crate::cluster::security::{
    auth_nonce, auth_response, node_id_from_peer_certs, secrets_equal, verify_tls_node_identity,
};
use crate::cluster::state::ClusterMeta;

const MAX_FRAME: u32 = 64 * 1024 * 1024;
/// Largest accepted JSON-encoded snapshot frame. Snapshot chunks are sent in
/// `snapshot_max_chunk_size` (1 MiB) pieces, which inflate to a few MiB as a
/// JSON array of byte values. Capping the declared size keeps an
/// authenticated peer that advertises a snapshot from reserving a large slice
/// of the snapshot read budget for the whole snapshot timeout.
const MAX_SNAPSHOT_FRAME: u32 = 8 * 1024 * 1024;
/// Post-auth control-plane frames (Raft RPC, admin). This must match the
/// writer's MAX_FRAME: a single Raft log entry (e.g. `SeedFromStandalone`)
/// has no chunking, so a smaller read cap would accept it on the leader and
/// make it unreplicable to every learner.
const MAX_CONTROL_FRAME: u32 = MAX_FRAME;
/// Small control frames are bounded by the authenticated connection cap, so
/// keep them outside the shared byte budgets to preserve capacity for
/// heartbeats and other liveness traffic even while large reads are stalled.
const MAX_UNBUDGETED_CONTROL_FRAME: u32 = 256 * 1024;
/// Bound unauthenticated frames (challenge/auth) to limit DoS before AuthOk.
const MAX_AUTH_FRAME: u32 = 8 * 1024;
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const CONTROL_READ_TIMEOUT: Duration = Duration::from_secs(30);
const ACCEPT_ERROR_RETRY_DELAY: Duration = Duration::from_millis(100);

/// Logs a failed control-plane `accept` and backs off before the listener
/// retries; a transient accept error must not stop Raft RPC handling.
async fn control_accept_backoff(e: std::io::Error) {
    tracing::warn!(error = %e, "cluster control accept failed; retrying");
    tokio::time::sleep(ACCEPT_ERROR_RETRY_DELAY).await;
}
/// Cap concurrent authenticated control-plane requests.
const MAX_CONTROL_CONN_INFLIGHT: usize = 512;
/// Cap aggregate resident memory for non-snapshot control reads above the
/// small-frame allowance.
const MAX_CONTROL_READ_BYTES_INFLIGHT: usize = 64 * 1024 * 1024;
static CONTROL_READ_BYTES_INFLIGHT: AtomicUsize = AtomicUsize::new(0);
/// Keep large snapshot reads on a separate budget so stalled snapshots cannot
/// consume the capacity required by ordinary Raft/control traffic.
const MAX_SNAPSHOT_READ_BYTES_INFLIGHT: usize = 192 * 1024 * 1024;
static SNAPSHOT_READ_BYTES_INFLIGHT: AtomicUsize = AtomicUsize::new(0);
static CONTROL_CONN_INFLIGHT: AtomicUsize = AtomicUsize::new(0);
/// Preserve a global cap on half-open TLS/auth handshakes before spawning work.
const MAX_PREAUTH_CONN_INFLIGHT: usize = 512;
/// Cap half-open auth handshakes per source IP so one source cannot consume
/// the entire global pre-authentication budget.
const MAX_PREAUTH_CONN_PER_IP: usize = 16;
/// Slots reserved for configured cluster members/peers.
///
/// Every inter-node operation opens a fresh TCP connection, so a flood of
/// half-open unauthenticated connections can otherwise consume the whole
/// [`MAX_PREAUTH_CONN_INFLIGHT`] budget and starve heartbeats/Raft traffic —
/// fencing live nodes and releasing their ownership. Member sources draw from
/// this separate counter instead, so only the non-member budget is saturable.
const MAX_PREAUTH_MEMBER_CONN_INFLIGHT: usize = 64;

/// Pre-authentication connection budget for one control listener.
struct PreauthBudget {
    /// Slots held by sources that are not configured members.
    global: AtomicUsize,
    /// Slots held by configured member/peer sources.
    member: AtomicUsize,
    /// Half-open connections per non-member source address.
    per_ip: Mutex<BTreeMap<IpAddr, usize>>,
}

impl PreauthBudget {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            global: AtomicUsize::new(0),
            member: AtomicUsize::new(0),
            per_ip: Mutex::new(BTreeMap::new()),
        })
    }

    /// Bucket key for the per-source cap. An IPv6 host normally controls at
    /// least a /64, so keying on the exact address lets one host spend the
    /// whole shared budget with 32 addresses. Members are exempt.
    fn per_ip_key(peer: IpAddr) -> IpAddr {
        match peer {
            // A dual-stack listener reports IPv4 peers as ::ffff:a.b.c.d.
            // Clearing the low 64 bits would collapse every IPv4 source into
            // one bucket, so canonicalize the mapping first.
            IpAddr::V6(v6) => {
                if let Some(v4) = v6.to_ipv4_mapped() {
                    return IpAddr::V4(v4);
                }
                let mut octets = v6.octets();
                octets[8..].fill(0);
                IpAddr::V6(std::net::Ipv6Addr::from(octets))
            }
            IpAddr::V4(_) => peer,
        }
    }

    /// Take a pre-auth slot for `peer`. Member sources are admitted from the
    /// reserved budget and bypass the shared per-source cap (several members
    /// can share one NAT/host address and member RPCs must never queue).
    fn try_acquire(self: &Arc<Self>, peer: IpAddr, member_source: bool) -> Option<PreauthGuard> {
        let (counter, max) = if member_source {
            (&self.member, MAX_PREAUTH_MEMBER_CONN_INFLIGHT)
        } else {
            (&self.global, MAX_PREAUTH_CONN_INFLIGHT)
        };
        if counter.fetch_add(1, Ordering::AcqRel) >= max {
            counter.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        if !member_source {
            let key = Self::per_ip_key(peer);
            let mut guard = self.per_ip.lock();
            let count = guard.entry(key).or_insert(0);
            if *count >= MAX_PREAUTH_CONN_PER_IP {
                drop(guard);
                counter.fetch_sub(1, Ordering::AcqRel);
                return None;
            }
            *count += 1;
        }
        Some(PreauthGuard {
            budget: Arc::clone(self),
            peer,
            member_source,
        })
    }
}

/// Releases the pre-auth slot acquired by [`PreauthBudget::try_acquire`].
struct PreauthGuard {
    budget: Arc<PreauthBudget>,
    peer: IpAddr,
    member_source: bool,
}

impl Drop for PreauthGuard {
    fn drop(&mut self) {
        if self.member_source {
            self.budget.member.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        self.budget.global.fetch_sub(1, Ordering::AcqRel);
        let mut guard = self.budget.per_ip.lock();
        let key = PreauthBudget::per_ip_key(self.peer);
        if let Some(count) = guard.get_mut(&key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.remove(&key);
            }
        }
    }
}
/// Bounds an entire authenticated client round trip (connect + TLS + auth +
/// write + response read). Callers like `ClusterManager::block_on_write`
/// invoke this synchronously from the RTMP poll thread when forwarding a
/// write to the leader, so an unbounded call here can stall every
/// connection's poll for as long as the OS TCP timeout.
const ROUNDTRIP_TIMEOUT: Duration = Duration::from_secs(8);
/// Snapshots may be tens of MiB; the synchronous control-write bound is too
/// tight for serialize + transfer + install on a slow link.
pub(crate) const SNAPSHOT_ROUNDTRIP_TIMEOUT: Duration = Duration::from_secs(120);

/// Combined IO trait so we can box plain TCP or rustls streams.
trait ClusterIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> ClusterIo for T {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinPeerInfo {
    pub node_id: NodeId,
    pub control_addr: String,
    pub media_addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlMessage {
    /// Server-issued anti-replay nonce; first frame on a new connection.
    AuthChallenge {
        nonce: Vec<u8>,
    },
    Auth {
        node_id: NodeId,
        response: String,
    },
    AuthOk {
        node_id: NodeId,
    },
    AuthFail,
    /// JSON-encoded `AppendEntriesRequest<TypeConfig>`.
    RaftAppend(serde_json::Value),
    RaftAppendResp(serde_json::Value),
    /// JSON-encoded `VoteRequest`.
    RaftVote(serde_json::Value),
    RaftVoteResp(serde_json::Value),
    /// JSON-encoded `InstallSnapshotRequest<TypeConfig>`.
    RaftSnapshot(serde_json::Value),
    RaftSnapshotResp(serde_json::Value),
    JoinRequest {
        node_id: NodeId,
        control_addr: String,
        media_addr: String,
        /// HTTP-API `admin_proof` over [`join_admin_proof_payload`].
        #[serde(default)]
        proof: String,
    },
    JoinResponse {
        ok: bool,
        message: String,
        #[serde(default)]
        cluster_id: String,
        #[serde(default)]
        peers: Vec<JoinPeerInfo>,
    },
    AdminDrain {
        node_id: NodeId,
        /// HTTP-API `admin_proof` over `AdminDrain:{node_id}`.
        #[serde(default)]
        proof: String,
    },
    AdminResume {
        node_id: NodeId,
        /// HTTP-API `admin_proof` over `AdminResume:{node_id}`.
        #[serde(default)]
        proof: String,
    },
    AdminRemove {
        node_id: NodeId,
    },
    AdminOk,
    AdminErr {
        message: String,
    },
    /// Kick live RTMP sessions for a stream being deleted (every node).
    DrainStream {
        stream_id: String,
    },
    /// Revoke a viewer play key on every RTMP bridge.
    RevokeViewer {
        viewer_id: String,
    },
    /// Query how many live RTMP sessions reference `stream_id` on this node.
    SessionCountReq {
        stream_id: String,
    },
    SessionCountResp {
        count: u64,
    },
    /// Idempotent topology refresh (no membership change).
    TopologyReq,
    TopologyResp {
        ok: bool,
        message: String,
        #[serde(default)]
        cluster_id: String,
        #[serde(default)]
        peers: Vec<JoinPeerInfo>,
    },
    StatsProxyReq {
        stream_id: String,
    },
    StatsProxyResp {
        body: serde_json::Value,
    },
    Heartbeat {
        node_id: NodeId,
        health: String,
        load: f64,
        #[serde(default)]
        control_addr: String,
        #[serde(default)]
        media_addr: String,
        #[serde(default)]
        publishers: u64,
        #[serde(default)]
        players: u64,
        /// Per-stream active player counts `(stream_id, count)`.
        #[serde(default)]
        stream_players: Vec<(String, u64)>,
        /// Per-viewer (play-key) active player counts `(viewer_id, count)`.
        #[serde(default)]
        viewer_players: Vec<(String, u64)>,
        /// Display name (`CLUSTER_NODE_NAME`); absent when unset and from
        /// nodes that do not know the field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node_name: Option<String>,
    },
    /// Follower-forwarded durable mutation (`ClusterCommand` as JSON).
    ClientWrite {
        req: serde_json::Value,
        #[serde(default)]
        proof: String,
    },
    /// `{"ok":true,"data":...}` or `{"ok":false,"error":"..."}`.
    ClientWriteResp(serde_json::Value),
    /// Follower-forwarded OpenRaft membership change (JSON `ChangeMembers`).
    ChangeMembership {
        req: serde_json::Value,
        proof: String,
    },
    ChangeMembershipResp {
        ok: bool,
        message: String,
    },
}

pub async fn write_frame<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    msg: &ControlMessage,
) -> Result<(), std::io::Error> {
    let bytes = serde_json::to_vec(msg).map_err(std::io::Error::other)?;
    if bytes.len() > MAX_FRAME as usize {
        return Err(std::io::Error::other("frame too large"));
    }
    w.write_u32(bytes.len() as u32).await?;
    w.write_all(&bytes).await?;
    w.flush().await?;
    Ok(())
}

pub async fn read_frame<R: AsyncReadExt + Unpin>(
    r: &mut R,
) -> Result<
    (
        ControlMessage,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    ),
    std::io::Error,
> {
    // Client-side response reader: a peer may legally write a response up to
    // MAX_FRAME (e.g. a large StatsProxyResp), so allow large non-snapshot
    // frames here. Budgeting is still applied inside the shared reader, and the
    // guard is returned so the caller keeps it alive until the decoded payload
    // has been consumed instead of releasing the budget at decode time.
    read_budgeted_frame(r, true).await
}

async fn read_control_frame<R: AsyncReadExt + Unpin>(
    r: &mut R,
) -> Result<
    (
        ControlMessage,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    ),
    std::io::Error,
> {
    read_budgeted_frame(r, false).await
}

/// Classify a peeked frame prefix as a Raft snapshot.
///
/// Returns `Some(true)` only when the `{"RaftSnapshot` tag is positively
/// identified, `Some(false)` when the peek positively identifies a different
/// variant, and `None` when the peek is inconclusive — the prefix is all
/// whitespace, or the tag could straddle the peek window. An inconclusive peek
/// must never be treated as proof of a snapshot: `read_frame` legitimately
/// accepts large non-snapshot responses (`StatsProxyResp`) that only
/// `allow_large_non_snapshot` admits, so a guess would reject valid traffic.
fn classify_snapshot_prefix(prefix: &[u8]) -> Option<bool> {
    const SNAPSHOT_TAG: &[u8] = b"{\"RaftSnapshot";
    match prefix.iter().position(|b| !b.is_ascii_whitespace()) {
        Some(i) if i + SNAPSHOT_TAG.len() <= prefix.len() => {
            Some(prefix[i..].starts_with(SNAPSHOT_TAG))
        }
        _ => None,
    }
}

/// Read one length-prefixed JSON control frame and reserve it against the
/// matching in-flight byte budget.
///
/// The budget class is chosen by peeking the JSON variant prefix, not the
/// attacker-declared length: serde externally-tagged enums serialize as
/// `{"Variant":...}`, so a non-snapshot frame cannot charge the shared
/// snapshot budget merely by advertising a snapshot-sized length.
/// `allow_large_non_snapshot` permits response types (e.g. `StatsProxyResp`)
/// that may legally exceed `MAX_CONTROL_FRAME` up to `MAX_FRAME`.
async fn read_budgeted_frame<R: AsyncReadExt + Unpin>(
    r: &mut R,
    allow_large_non_snapshot: bool,
) -> Result<
    (
        ControlMessage,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    ),
    std::io::Error,
> {
    // Authenticated traffic may carry RaftSnapshot payloads up to MAX_FRAME;
    // non-snapshot control messages stay capped at MAX_CONTROL_FRAME after
    // decode so a peer cannot inflate ordinary RPCs to snapshot size.
    //
    // Header and variant prefix are bounded by the standard control timeout;
    // the (potentially multi-megabyte) snapshot body instead gets the
    // snapshot round-trip timeout, matching what OpenRaft and the sending
    // transport already allow for a chunk transfer. A fixed 30 s body
    // timeout would abort chunks the sender is still allowed to deliver.
    const PEEK: usize = 32;
    let (len, prefix, prefix_len) = tokio::time::timeout(CONTROL_READ_TIMEOUT, async {
        let len = r.read_u32().await?;
        if len > MAX_FRAME {
            return Err(std::io::Error::other("frame too large"));
        }
        // Peek the variant tag before allocating/reserving so the budget
        // class matches the actual message type. serde externally-tagged
        // enums serialize as `{"Variant":...}`, so a non-snapshot frame
        // cannot charge the shared snapshot budget merely by advertising a
        // snapshot-sized length. serde_json skips leading JSON whitespace
        // before dispatching on the variant tag, so trim it first or a
        // pretty-printed frame is misclassified as a control.
        let mut prefix = [0u8; PEEK];
        let prefix_len = (len as usize).min(PEEK);
        r.read_exact(&mut prefix[..prefix_len]).await?;
        // Early reject only on a positively identified snapshot tag: an
        // inconclusive peek proves nothing, and `read_frame` accepts large
        // non-snapshot responses that `allow_large_non_snapshot` permits.
        // The authoritative snapshot cap is re-checked after decode below,
        // where the variant is known for certain.
        if classify_snapshot_prefix(&prefix[..prefix_len]) == Some(true) && len > MAX_SNAPSHOT_FRAME
        {
            return Err(std::io::Error::other("snapshot frame too large"));
        }
        Ok::<_, std::io::Error>((len, prefix, prefix_len))
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "control read timeout"))??;

    // `write_frame` emits compact JSON with no leading whitespace, so every
    // frame this codebase produces classifies conclusively here. An
    // inconclusive peek therefore means a hand-crafted padded frame, and the
    // safe direction is the *stricter* control budget: a padded snapshot must
    // not be able to reach the larger snapshot allowance. The snapshot cap
    // itself is enforced authoritatively after decode, below.
    let snapshot_prefix = classify_snapshot_prefix(&prefix[..prefix_len]) == Some(true);

    let read_budget = if len <= MAX_UNBUDGETED_CONTROL_FRAME {
        None
    } else {
        let (counter, max, error) = if snapshot_prefix {
            (
                &SNAPSHOT_READ_BYTES_INFLIGHT,
                MAX_SNAPSHOT_READ_BYTES_INFLIGHT,
                "snapshot read memory budget exceeded",
            )
        } else {
            (
                &CONTROL_READ_BYTES_INFLIGHT,
                MAX_CONTROL_READ_BYTES_INFLIGHT,
                "control read memory budget exceeded",
            )
        };
        Some(
            crate::cluster::security::try_reserve_inflight_bytes(counter, max, len as usize)
                .map_err(|_| std::io::Error::other(error))?,
        )
    };

    let body_timeout = if snapshot_prefix {
        SNAPSHOT_ROUNDTRIP_TIMEOUT
    } else {
        CONTROL_READ_TIMEOUT
    };
    tokio::time::timeout(body_timeout, async {
        let mut buf = Vec::with_capacity(len as usize);
        buf.extend_from_slice(&prefix[..prefix_len]);
        if (len as usize) > prefix_len {
            buf.resize(len as usize, 0);
            r.read_exact(&mut buf[prefix_len..]).await?;
        }
        let msg: ControlMessage = serde_json::from_slice(&buf).map_err(std::io::Error::other)?;
        let is_snapshot = matches!(
            msg,
            ControlMessage::RaftSnapshot(_) | ControlMessage::RaftSnapshotResp(_)
        );
        // Authoritative snapshot cap, applied now that the variant is known.
        // The pre-decode peek can be inconclusive (a padded tag that straddles
        // the window), so this is what actually bounds a snapshot frame at
        // MAX_SNAPSHOT_FRAME regardless of how the variant was spelled.
        if is_snapshot && len > MAX_SNAPSHOT_FRAME {
            return Err(std::io::Error::other("snapshot frame too large"));
        }
        if !is_snapshot && !allow_large_non_snapshot && len > MAX_CONTROL_FRAME {
            return Err(std::io::Error::other("frame too large"));
        }
        Ok((msg, read_budget))
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "control read timeout"))?
}

async fn read_frame_max<R: AsyncReadExt + Unpin>(
    r: &mut R,
    max: u32,
) -> Result<ControlMessage, std::io::Error> {
    let len = r.read_u32().await?;
    if len > max {
        return Err(std::io::Error::other("frame too large"));
    }
    let mut buf = vec![0u8; len as usize];
    r.read_exact(&mut buf).await?;
    serde_json::from_slice(&buf).map_err(std::io::Error::other)
}

async fn read_auth_frame<R: AsyncReadExt + Unpin>(
    r: &mut R,
) -> Result<ControlMessage, std::io::Error> {
    tokio::time::timeout(AUTH_TIMEOUT, read_frame_max(r, MAX_AUTH_FRAME))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "auth timeout"))?
}

pub struct NetworkFactory {
    pub nodes: Arc<RwLock<BTreeMap<NodeId, BasicNode>>>,
    pub secret: String,
    pub local_id: NodeId,
    pub tls_client: Option<Arc<ClientConfig>>,
}

impl NetworkFactory {
    pub fn new(local_id: NodeId, secret: String, tls_client: Option<Arc<ClientConfig>>) -> Self {
        Self {
            nodes: Arc::new(RwLock::new(BTreeMap::new())),
            secret,
            local_id,
            tls_client,
        }
    }

    pub fn upsert_node(&self, id: NodeId, addr: String) {
        self.nodes.write().insert(id, BasicNode { addr });
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network =
        Adapter<TypeConfig, NetworkConnection, crate::cluster::raft::state_machine::SnapshotBuf>;

    async fn new_client(&mut self, target: NodeId, node: &BasicNode) -> Self::Network {
        NetworkConnection {
            target,
            target_node: node.clone(),
            secret: self.secret.clone(),
            local_id: self.local_id,
            tls_client: self.tls_client.clone(),
        }
        .into_v2()
    }
}

pub struct NetworkConnection {
    target: NodeId,
    target_node: BasicNode,
    secret: String,
    local_id: NodeId,
    tls_client: Option<Arc<ClientConfig>>,
}

impl NetworkConnection {
    /// One authenticated control round trip. `hard_deadline` is the caller's
    /// own bound on top of the transport's message-type default (e.g. the
    /// openraft `RPCOption::hard_ttl()` for snapshot chunks), so an RPC never
    /// outlives the deadline openraft will cancel it at.
    async fn roundtrip(
        &mut self,
        req: ControlMessage,
        hard_deadline: Option<Duration>,
    ) -> Result<ControlMessage, typ::RPCError> {
        let addr = &self.target_node.addr;
        let call = authed_roundtrip_inner(
            addr,
            &self.secret,
            self.local_id,
            self.tls_client.clone(),
            req,
        );
        let result = match hard_deadline {
            Some(t) => tokio::time::timeout(t, call)
                .await
                .unwrap_or_else(|_| Err(format!("control round trip to {addr} timed out"))),
            None => call.await,
        };
        result.map(|(msg, _read_budget)| msg).map_err(|e| {
            if e.contains("connect") || e.contains("tcp") {
                RPCError::Unreachable(Unreachable::new(&std::io::Error::other(e)))
            } else {
                RPCError::Network(NetworkError::new(&std::io::Error::other(e)))
            }
        })
    }
}

/// Remap transport-level `RPCError` to a different Raft error payload type.
fn map_rpc_transport_err<E: std::error::Error>(e: typ::RPCError) -> typ::RPCError<E> {
    match e {
        RPCError::Timeout(x) => RPCError::Timeout(x),
        RPCError::Unreachable(x) => RPCError::Unreachable(x),
        RPCError::Network(x) => RPCError::Network(x),
        RPCError::RemoteError(r) => {
            RPCError::Network(NetworkError::new(&std::io::Error::other(format!("{r}"))))
        }
    }
}

impl RaftNetwork<TypeConfig> for NetworkConnection {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<TypeConfig>, typ::RPCError> {
        let req =
            serde_json::to_value(&rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        match self
            .roundtrip(ControlMessage::RaftAppend(req), None)
            .await?
        {
            ControlMessage::RaftAppendResp(v) => {
                let parsed: Result<AppendEntriesResponse<TypeConfig>, typ::RaftError> =
                    serde_json::from_value(v)
                        .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                match parsed {
                    Ok(r) => Ok(r),
                    Err(e) => Err(RPCError::RemoteError(RemoteError::new(self.target, e))),
                }
            }
            _ => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unexpected response"),
            ))),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<InstallSnapshotResponse<TypeConfig>, typ::RPCError<InstallSnapshotError>> {
        let req =
            serde_json::to_value(&rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let msg = self
            .roundtrip(ControlMessage::RaftSnapshot(req), Some(option.hard_ttl()))
            .await
            .map_err(map_rpc_transport_err)?;
        match msg {
            ControlMessage::RaftSnapshotResp(v) => {
                let parsed: Result<
                    InstallSnapshotResponse<TypeConfig>,
                    typ::RaftError<InstallSnapshotError>,
                > = serde_json::from_value(v)
                    .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                match parsed {
                    Ok(r) => Ok(r),
                    Err(e) => Err(RPCError::RemoteError(RemoteError::new(self.target, e))),
                }
            }
            _ => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unexpected response"),
            ))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, typ::RPCError> {
        let req =
            serde_json::to_value(&rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        match self.roundtrip(ControlMessage::RaftVote(req), None).await? {
            ControlMessage::RaftVoteResp(v) => {
                let parsed: Result<VoteResponse<TypeConfig>, typ::RaftError> =
                    serde_json::from_value(v)
                        .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                match parsed {
                    Ok(r) => Ok(r),
                    Err(e) => Err(RPCError::RemoteError(RemoteError::new(self.target, e))),
                }
            }
            _ => Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("unexpected response"),
            ))),
        }
    }
}

/// Result of accepting a join request (topology for the joiner).
pub type JoinAcceptFn = Arc<
    dyn Fn(NodeId, String, String, String) -> Result<(String, Vec<JoinPeerInfo>), String>
        + Send
        + Sync,
>;

/// Returns true when `node_id` is in the current Raft membership.
pub type MembershipFn = Arc<dyn Fn(NodeId) -> bool + Send + Sync>;

/// Returns true when `ip` is the source address of a configured cluster
/// member/peer, i.e. a source that must not compete with unauthenticated
/// traffic for the shared pre-auth connection budget.
pub type MemberSourceFn = Arc<dyn Fn(IpAddr) -> bool + Send + Sync>;

/// Verifies an HTTP-API-signed membership change (`admin_proof`).
pub type AdminProofFn = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

/// Leader-forward context for inter-node `ClientWrite` on followers.
#[derive(Clone)]
pub struct ClientWriteForwardCtx {
    pub secret: String,
    pub local_id: NodeId,
    pub meta: Arc<ClusterMeta>,
    pub tls_client: Option<Arc<ClientConfig>>,
}

/// Peer heartbeat payload (addrs + session counts for aggregation).
#[derive(Debug, Clone)]
pub struct HeartbeatInfo {
    pub node_id: NodeId,
    pub health: String,
    pub load: f64,
    pub control_addr: String,
    pub media_addr: String,
    pub publishers: u64,
    pub players: u64,
    pub stream_players: Vec<(String, u64)>,
    pub viewer_players: Vec<(String, u64)>,
    pub node_name: Option<String>,
}

/// Wiring shared by every control-plane listener entry point.
///
/// The accept loop needs a lot of collaborators; bundling them keeps the
/// listener signatures small and means a new callback is threaded through one
/// type instead of every entry point.
pub struct ControlPlaneListenerConfig {
    /// Shared cluster secret used to authenticate peers.
    pub secret: String,
    /// This node's id, announced during the handshake.
    pub local_id: NodeId,
    /// Raft handle for dispatching membership RPCs.
    pub raft: Raft,
    /// Handles a join request from a prospective member.
    pub on_join: JoinAcceptFn,
    /// Records a peer heartbeat.
    pub on_heartbeat: Arc<dyn Fn(HeartbeatInfo) + Send + Sync>,
    /// Handles an authenticated admin control message.
    pub on_admin: Arc<dyn Fn(ControlMessage) -> ControlMessage + Send + Sync>,
    /// Renders local stream stats for a stats request.
    pub on_stats: Arc<dyn Fn(String) -> serde_json::Value + Send + Sync>,
    /// Returns true when a node id is in the current Raft membership.
    pub is_member: MembershipFn,
    /// Verifies HTTP-API-signed membership changes.
    pub verify_admin_proof: AdminProofFn,
    /// Leader-forward context for inter-node `ClientWrite` on followers.
    pub write_forward: Option<ClientWriteForwardCtx>,
    /// TLS acceptor config when inter-node TLS is enabled.
    pub tls_server: Option<Arc<ServerConfig>>,
}

/// Accept control-plane connections and dispatch Raft / admin messages.
pub async fn serve_control_plane(
    bind: SocketAddr,
    secret: String,
    local_id: NodeId,
    raft: Raft,
    on_join: JoinAcceptFn,
    on_heartbeat: Arc<dyn Fn(HeartbeatInfo) + Send + Sync>,
    on_admin: Arc<dyn Fn(ControlMessage) -> ControlMessage + Send + Sync>,
    on_stats: Arc<dyn Fn(String) -> serde_json::Value + Send + Sync>,
    is_member: MembershipFn,
    verify_admin_proof: AdminProofFn,
    write_forward: Option<ClientWriteForwardCtx>,
    tls_server: Option<Arc<ServerConfig>>,
) -> Result<(), std::io::Error> {
    let listener = TcpListener::bind(bind).await?;
    serve_control_plane_listener(
        listener,
        secret,
        local_id,
        raft,
        on_join,
        on_heartbeat,
        on_admin,
        on_stats,
        is_member,
        verify_admin_proof,
        write_forward,
        tls_server,
    )
    .await
}

/// Serve on an already-bound listener (bind-before-spawn startup).
///
/// No source is exempt from the shared pre-auth budget; use
/// [`serve_control_plane_listener_with_member_sources`] to reserve capacity
/// for configured cluster members.
pub async fn serve_control_plane_listener(
    listener: TcpListener,
    secret: String,
    local_id: NodeId,
    raft: Raft,
    on_join: JoinAcceptFn,
    on_heartbeat: Arc<dyn Fn(HeartbeatInfo) + Send + Sync>,
    on_admin: Arc<dyn Fn(ControlMessage) -> ControlMessage + Send + Sync>,
    on_stats: Arc<dyn Fn(String) -> serde_json::Value + Send + Sync>,
    is_member: MembershipFn,
    verify_admin_proof: AdminProofFn,
    write_forward: Option<ClientWriteForwardCtx>,
    tls_server: Option<Arc<ServerConfig>>,
) -> Result<(), std::io::Error> {
    serve_control_plane_listener_with_member_sources(
        listener,
        ControlPlaneListenerConfig {
            secret,
            local_id,
            raft,
            on_join,
            on_heartbeat,
            on_admin,
            on_stats,
            is_member,
            verify_admin_proof,
            write_forward,
            tls_server,
        },
        Arc::new(|_ip: IpAddr| false),
    )
    .await
}

/// Serve on an already-bound listener, reserving pre-auth capacity for
/// configured member/peer source addresses.
///
/// Inter-node RPCs each open a fresh connection, so a flood of half-open
/// unauthenticated connections must not be able to consume every accept slot:
/// `is_member_source` classifies a source address as a member, and those take
/// a slot from a separate reserved counter. A flood can therefore only
/// exhaust the non-member budget.
pub async fn serve_control_plane_listener_with_member_sources(
    listener: TcpListener,
    config: ControlPlaneListenerConfig,
    is_member_source: MemberSourceFn,
) -> Result<(), std::io::Error> {
    let ControlPlaneListenerConfig {
        secret,
        local_id,
        raft,
        on_join,
        on_heartbeat,
        on_admin,
        on_stats,
        is_member,
        verify_admin_proof,
        write_forward,
        tls_server,
    } = config;
    let acceptor = tls_server.map(TlsAcceptor::from);
    let tls_required = acceptor.is_some();
    let preauth_budget = PreauthBudget::new();
    let bind = listener
        .local_addr()
        .unwrap_or_else(|_| "0.0.0.0:0".parse().expect("static bind parse"));
    tracing::info!(%bind, tls = tls_required, "cluster control plane listening");
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                control_accept_backoff(e).await;
                continue;
            }
        };
        let member_source = is_member_source(peer.ip());
        let Some(preauth) = preauth_budget.try_acquire(peer.ip(), member_source) else {
            tracing::debug!(
                %peer,
                member_source,
                "control connection rejected: preauth limit"
            );
            continue;
        };
        let secret = secret.clone();
        let raft = raft.clone();
        let on_join = Arc::clone(&on_join);
        let on_heartbeat = Arc::clone(&on_heartbeat);
        let on_admin = Arc::clone(&on_admin);
        let on_stats = Arc::clone(&on_stats);
        let is_member = Arc::clone(&is_member);
        let verify_admin_proof = Arc::clone(&verify_admin_proof);
        let write_forward = write_forward.clone();
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            let preauth = preauth;
            struct InflightGuard;
            impl Drop for InflightGuard {
                fn drop(&mut self) {
                    CONTROL_CONN_INFLIGHT.fetch_sub(1, Ordering::AcqRel);
                }
            }
            let result = async {
                if let Some(ref acc) = acceptor {
                    let tls = tokio::time::timeout(AUTH_TIMEOUT, acc.accept(stream))
                        .await
                        .map_err(|_| {
                            std::io::Error::new(std::io::ErrorKind::TimedOut, "tls accept timeout")
                        })??;
                    let cert_node_id = tls
                        .get_ref()
                        .1
                        .peer_certificates()
                        .and_then(node_id_from_peer_certs);
                    let mut tls_stream = tls;
                    let peer_id = server_auth_handshake(
                        &mut tls_stream,
                        peer.ip(),
                        &secret,
                        local_id,
                        tls_required,
                        cert_node_id,
                    )
                    .await?;
                    drop(preauth);
                    if CONTROL_CONN_INFLIGHT.fetch_add(1, Ordering::AcqRel)
                        >= MAX_CONTROL_CONN_INFLIGHT
                    {
                        CONTROL_CONN_INFLIGHT.fetch_sub(1, Ordering::AcqRel);
                        return Err(std::io::Error::other(
                            "control connection rejected: inflight limit",
                        ));
                    }
                    let _inflight = InflightGuard;
                    handle_authenticated_control_conn(
                        &mut tls_stream,
                        peer_id,
                        local_id,
                        raft,
                        on_join,
                        on_heartbeat,
                        on_admin,
                        on_stats,
                        is_member,
                        verify_admin_proof,
                        write_forward,
                    )
                    .await
                } else {
                    let mut tcp = stream;
                    let peer_id = server_auth_handshake(
                        &mut tcp,
                        peer.ip(),
                        &secret,
                        local_id,
                        tls_required,
                        None,
                    )
                    .await?;
                    drop(preauth);
                    if CONTROL_CONN_INFLIGHT.fetch_add(1, Ordering::AcqRel)
                        >= MAX_CONTROL_CONN_INFLIGHT
                    {
                        CONTROL_CONN_INFLIGHT.fetch_sub(1, Ordering::AcqRel);
                        return Err(std::io::Error::other(
                            "control connection rejected: inflight limit",
                        ));
                    }
                    let _inflight = InflightGuard;
                    handle_authenticated_control_conn(
                        &mut tcp,
                        peer_id,
                        local_id,
                        raft,
                        on_join,
                        on_heartbeat,
                        on_admin,
                        on_stats,
                        is_member,
                        verify_admin_proof,
                        write_forward,
                    )
                    .await
                }
            }
            .await;
            if let Err(e) = result {
                tracing::debug!(%peer, error=%e, "control connection closed");
            }
        });
    }
}

async fn server_auth_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    peer: IpAddr,
    secret: &str,
    local_id: NodeId,
    tls_required: bool,
    cert_node_id: Option<u64>,
) -> Result<NodeId, std::io::Error> {
    if crate::cluster::security::cluster_auth_rate_limited(peer) {
        write_frame(stream, &ControlMessage::AuthFail).await?;
        return Err(std::io::Error::other("auth rate limited"));
    }
    let nonce = auth_nonce();
    write_frame(
        stream,
        &ControlMessage::AuthChallenge {
            nonce: nonce.clone(),
        },
    )
    .await?;
    let auth = read_auth_frame(stream).await?;
    let ControlMessage::Auth { node_id, response } = auth else {
        crate::cluster::security::record_cluster_auth_failure(peer);
        write_frame(stream, &ControlMessage::AuthFail).await?;
        return Err(std::io::Error::other("expected Auth"));
    };
    let expected = auth_response(secret, node_id, &nonce);
    if !secrets_equal(&expected, &response) {
        crate::cluster::security::record_cluster_auth_failure(peer);
        write_frame(stream, &ControlMessage::AuthFail).await?;
        return Err(std::io::Error::other("auth fail"));
    }
    verify_tls_node_identity(tls_required, cert_node_id, node_id)?;
    crate::cluster::security::clear_cluster_auth_failures(peer);
    write_frame(stream, &ControlMessage::AuthOk { node_id: local_id }).await?;
    Ok(node_id)
}

async fn client_auth_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    secret: &str,
    local_id: NodeId,
) -> Result<(), std::io::Error> {
    let challenge = read_auth_frame(stream).await?;
    let ControlMessage::AuthChallenge { nonce } = challenge else {
        return Err(std::io::Error::other("expected AuthChallenge"));
    };
    let response = auth_response(secret, local_id, &nonce);
    write_frame(
        stream,
        &ControlMessage::Auth {
            node_id: local_id,
            response,
        },
    )
    .await?;
    match read_auth_frame(stream).await? {
        ControlMessage::AuthOk { .. } => Ok(()),
        _ => Err(std::io::Error::other("auth failed")),
    }
}

async fn handle_authenticated_control_conn<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    peer_id: NodeId,
    local_id: NodeId,
    raft: Raft,
    on_join: JoinAcceptFn,
    on_heartbeat: Arc<dyn Fn(HeartbeatInfo) + Send + Sync>,
    on_admin: Arc<dyn Fn(ControlMessage) -> ControlMessage + Send + Sync>,
    on_stats: Arc<dyn Fn(String) -> serde_json::Value + Send + Sync>,
    is_member: MembershipFn,
    verify_admin_proof: AdminProofFn,
    write_forward: Option<ClientWriteForwardCtx>,
) -> Result<(), std::io::Error> {
    let _ = local_id;
    // Keep the byte-budget guard alive for the entire request handling path,
    // including Raft snapshot installation, so decoded payloads cannot escape
    // aggregate accounting merely because the socket read has completed.
    let (msg, _read_budget) = read_control_frame(stream).await?;
    let resp = match msg {
        ControlMessage::RaftAppend(req) => {
            // No `is_member` gate here: the auth handshake above (shared
            // secret, plus per-node mTLS identity when enabled) is already
            // the trust boundary for raft transport RPCs. A learner freshly
            // added via add_learner cannot be in its own local membership
            // view yet — that view is only populated by processing the log
            // entries carried in exactly these RPCs — so gating on
            // `is_member` here would deadlock every new node's bootstrap.
            let parsed: AppendEntriesRequest<TypeConfig> =
                serde_json::from_value(req).map_err(std::io::Error::other)?;
            let r = raft
                .append_entries(parsed)
                .await
                .map(AppendEntriesResponse::from);
            let v =
                serde_json::to_value(&r).unwrap_or_else(|_| serde_json::json!({"error":"encode"}));
            ControlMessage::RaftAppendResp(v)
        }
        ControlMessage::RaftVote(req) => {
            // See RaftAppend above: no is_member gate, same bootstrap reason.
            let parsed: VoteRequest<TypeConfig> =
                serde_json::from_value(req).map_err(std::io::Error::other)?;
            let r = raft.vote(parsed).await;
            let v =
                serde_json::to_value(&r).unwrap_or_else(|_| serde_json::json!({"error":"encode"}));
            ControlMessage::RaftVoteResp(v)
        }
        ControlMessage::RaftSnapshot(req) => {
            // See RaftAppend above: no is_member gate, same bootstrap reason.
            let parsed: InstallSnapshotRequest<TypeConfig> =
                serde_json::from_value(req).map_err(std::io::Error::other)?;
            let r = raft.install_snapshot(parsed).await;
            let v =
                serde_json::to_value(&r).unwrap_or_else(|_| serde_json::json!({"error":"encode"}));
            ControlMessage::RaftSnapshotResp(v)
        }
        ControlMessage::JoinRequest {
            node_id,
            control_addr,
            media_addr,
            proof,
        } => {
            // Direct joins must authenticate as the joining node. Existing
            // members may proxy a JoinRequest for a fresh learner (follower
            // forwarding to the leader after ForwardToLeader).
            if node_id != peer_id && !is_member(peer_id) {
                return Err(std::io::Error::other(
                    "join node_id must match authenticated peer",
                ));
            }
            let payload = crate::cluster::security::join_admin_proof_payload(
                node_id,
                &control_addr,
                &media_addr,
            );
            if !verify_admin_proof(&proof, &payload) {
                return Err(std::io::Error::other("invalid join admin proof"));
            }
            match on_join(node_id, control_addr, media_addr, proof) {
                Ok((cluster_id, peers)) => ControlMessage::JoinResponse {
                    ok: true,
                    message: "joined as learner".into(),
                    cluster_id,
                    peers,
                },
                Err(message) => ControlMessage::JoinResponse {
                    ok: false,
                    message,
                    cluster_id: String::new(),
                    peers: Vec::new(),
                },
            }
        }
        ControlMessage::TopologyReq => {
            if !is_member(peer_id) {
                return Err(std::io::Error::other("peer not in membership"));
            }
            on_admin(ControlMessage::TopologyReq)
        }
        ControlMessage::Heartbeat {
            node_id,
            health,
            load,
            control_addr,
            media_addr,
            publishers,
            players,
            stream_players,
            viewer_players,
            node_name,
        } => {
            // Bind heartbeats to the authenticated peer — a secret-holder must
            // not rewrite another member's addrs by spoofing node_id.
            if node_id != peer_id || !is_member(peer_id) {
                return Err(std::io::Error::other("heartbeat identity rejected"));
            }
            on_heartbeat(HeartbeatInfo {
                node_id: peer_id,
                health,
                load,
                control_addr,
                media_addr,
                publishers,
                players,
                stream_players,
                viewer_players,
                node_name,
            });
            ControlMessage::AdminOk
        }
        ControlMessage::StatsProxyReq { stream_id } => {
            if !is_member(peer_id) {
                return Err(std::io::Error::other("peer not in membership"));
            }
            ControlMessage::StatsProxyResp {
                body: on_stats(stream_id),
            }
        }
        ControlMessage::ClientWrite { req, proof } => {
            if !is_member(peer_id) {
                return Err(std::io::Error::other("peer not in membership"));
            }
            use crate::cluster::command::ClusterCommand;
            let cmd: ClusterCommand =
                serde_json::from_value(req.clone()).map_err(std::io::Error::other)?;
            // Every ClientWrite must carry an HTTP-API admin_proof (see
            // ClusterCommand::requires_admin_proof).
            if cmd.requires_admin_proof() {
                let req_str = serde_json::to_string(&req)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                if !verify_admin_proof(&proof, &req_str) {
                    return Err(std::io::Error::other("invalid client write admin proof"));
                }
            }
            use openraft::error::{ClientWriteError, RaftError};
            let write_result = tokio::time::timeout(
                crate::cluster::manager::RAFT_WRITE_TIMEOUT,
                raft.client_write(cmd.clone()),
            )
            .await;
            let body = match write_result {
                Err(_) => serde_json::json!({
                    "ok": false,
                    "error": crate::cluster::manager::RAFT_WRITE_TIMEOUT_MSG,
                }),
                Ok(Ok(resp)) => serde_json::json!({
                    "ok": true,
                    "data": resp.data,
                }),
                Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(ftl)))) => {
                    let Some(ctx) = write_forward.as_ref() else {
                        return Err(std::io::Error::other(
                            "client write forward unavailable on this node",
                        ));
                    };
                    let leader_addr =
                        ftl.leader_node
                            .as_ref()
                            .map(|n| n.addr.clone())
                            .or_else(|| {
                                ftl.leader_id
                                    .and_then(|id| ctx.meta.get(id).map(|(ctrl, _)| ctrl))
                            });
                    match leader_addr {
                        Some(addr) => match send_client_write(
                            &addr,
                            &ctx.secret,
                            ctx.local_id,
                            cmd,
                            proof,
                            ctx.tls_client.clone(),
                        )
                        .await
                        {
                            Ok(data) => serde_json::json!({
                                "ok": true,
                                "data": data,
                            }),
                            Err(e) => serde_json::json!({
                                "ok": false,
                                "error": e,
                            }),
                        },
                        None => serde_json::json!({
                            "ok": false,
                            "error": "no leader available to forward write",
                        }),
                    }
                }
                Ok(Err(e)) => serde_json::json!({
                    "ok": false,
                    "error": e.to_string(),
                }),
            };
            ControlMessage::ClientWriteResp(body)
        }
        ControlMessage::ChangeMembership { req, proof } => {
            if !is_member(peer_id) {
                return Err(std::io::Error::other("peer not in membership"));
            }
            let req_str =
                serde_json::to_string(&req).map_err(|e| std::io::Error::other(e.to_string()))?;
            if !verify_admin_proof(&proof, &req_str) {
                return Err(std::io::Error::other("invalid membership admin proof"));
            }
            use openraft::ChangeMembers;
            let change: ChangeMembers<NodeId, BasicNode> =
                serde_json::from_value(req).map_err(std::io::Error::other)?;
            let raft_for_change = raft.clone();
            let membership_write =
                tokio::spawn(async move { raft_for_change.change_membership(change, false).await });
            match tokio::time::timeout(
                crate::cluster::manager::RAFT_WRITE_TIMEOUT,
                membership_write,
            )
            .await
            {
                Ok(Ok(Ok(_))) => ControlMessage::ChangeMembershipResp {
                    ok: true,
                    message: "ok".into(),
                },
                Ok(Ok(Err(e))) => ControlMessage::ChangeMembershipResp {
                    ok: false,
                    message: e.to_string(),
                },
                Ok(Err(e)) => ControlMessage::ChangeMembershipResp {
                    ok: false,
                    message: format!("membership task failed: {e}"),
                },
                Err(_) => ControlMessage::ChangeMembershipResp {
                    ok: false,
                    // The transition keeps running in its own task; only the
                    // caller's wait is bounded.
                    message: crate::cluster::manager::RAFT_WRITE_TIMEOUT_MSG.into(),
                },
            }
        }
        admin @ (ControlMessage::AdminDrain { .. }
        | ControlMessage::AdminResume { .. }
        | ControlMessage::AdminRemove { .. }
        | ControlMessage::DrainStream { .. }
        | ControlMessage::RevokeViewer { .. }
        | ControlMessage::SessionCountReq { .. }) => {
            if !is_member(peer_id) {
                return Err(std::io::Error::other("peer not in membership"));
            }
            if let ControlMessage::AdminDrain { node_id, proof } = &admin {
                let payload = format!("AdminDrain:{node_id}");
                if !verify_admin_proof(proof, &payload) {
                    return Err(std::io::Error::other("invalid admin drain proof"));
                }
            }
            if let ControlMessage::AdminResume { node_id, proof } = &admin {
                let payload = format!("AdminResume:{node_id}");
                if !verify_admin_proof(proof, &payload) {
                    return Err(std::io::Error::other("invalid admin resume proof"));
                }
            }
            on_admin(admin)
        }
        other => {
            let _ = other;
            ControlMessage::AdminErr {
                message: "unsupported".into(),
            }
        }
    };
    write_frame(stream, &resp).await?;
    Ok(())
}

/// Extract TLS server name (host/IP without brackets or port) from an authority.
pub fn tls_server_name_from_addr(
    addr: &str,
) -> Result<rustls::pki_types::ServerName<'static>, String> {
    let host = if let Ok(sock) = addr.parse::<SocketAddr>() {
        match sock.ip() {
            std::net::IpAddr::V4(v4) => v4.to_string(),
            std::net::IpAddr::V6(v6) => v6.to_string(),
        }
    } else if let Some(rest) = addr.strip_prefix('[') {
        // [ipv6]:port
        rest.split(']').next().unwrap_or("localhost").to_string()
    } else {
        addr.rsplit_once(':')
            .map(|(h, _)| h.to_string())
            .unwrap_or_else(|| addr.to_string())
    };
    rustls::pki_types::ServerName::try_from(host).map_err(|e| format!("tls server name: {e}"))
}

async fn connect_raw(
    addr: &str,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<Box<dyn ClusterIo>, String> {
    let tcp = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect {addr}: {e}"))?;
    if let Some(cfg) = tls_client {
        let connector = TlsConnector::from(cfg);
        let server_name = tls_server_name_from_addr(addr)?;
        let tls = tokio::time::timeout(AUTH_TIMEOUT, connector.connect(server_name, tcp))
            .await
            .map_err(|_| format!("tls connect to {addr} timed out"))?
            .map_err(|e| format!("tls connect: {e}"))?;
        Ok(Box::new(tls))
    } else {
        Ok(Box::new(tcp))
    }
}

async fn authed_roundtrip_inner(
    addr: &str,
    secret: &str,
    local_id: NodeId,
    tls_client: Option<Arc<ClientConfig>>,
    msg: ControlMessage,
) -> Result<
    (
        ControlMessage,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    ),
    String,
> {
    let timeout = match &msg {
        ControlMessage::RaftSnapshot(_) | ControlMessage::RaftSnapshotResp(_) => {
            SNAPSHOT_ROUNDTRIP_TIMEOUT
        }
        _ => ROUNDTRIP_TIMEOUT,
    };
    tokio::time::timeout(
        timeout,
        authed_roundtrip_unbounded(addr, secret, local_id, tls_client, msg),
    )
    .await
    .unwrap_or_else(|_| Err(format!("control round trip to {addr} timed out")))
}

async fn authed_roundtrip_unbounded(
    addr: &str,
    secret: &str,
    local_id: NodeId,
    tls_client: Option<Arc<ClientConfig>>,
    msg: ControlMessage,
) -> Result<
    (
        ControlMessage,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    ),
    String,
> {
    let mut stream = connect_raw(addr, tls_client).await?;
    client_auth_handshake(&mut stream, secret, local_id)
        .await
        .map_err(|e| e.to_string())?;
    write_frame(&mut stream, &msg)
        .await
        .map_err(|e| e.to_string())?;
    read_frame(&mut stream).await.map_err(|e| e.to_string())
}

/// Joiner identity and proof carried in a `JoinRequest`. It is replayed
/// unchanged when a follower redirects the join to the leader, so grouping it
/// here keeps the join helpers within the parameter limit.
pub struct JoinRequestSpec {
    pub node_id: NodeId,
    pub control_addr: String,
    pub media_addr: String,
    pub proof: String,
}

/// Client helper: authenticated join against a bootstrap/leader node.
/// Returns `(cluster_id, peers)` on success.
pub async fn send_join(
    leader_addr: &str,
    secret: &str,
    spec: JoinRequestSpec,
    tls_client: Option<Arc<ClientConfig>>,
    allow_loopback: bool,
) -> Result<(String, Vec<JoinPeerInfo>), String> {
    if spec.proof.is_empty() {
        return Err(
            "CLUSTER_JOIN_PROOF is required for a fresh join; mint one via POST /api/v1/cluster/join-proof on an existing cluster member"
                .into(),
        );
    }
    send_join_with_hops(leader_addr, secret, &spec, tls_client, allow_loopback, 0).await
}

const MAX_JOIN_FORWARD_HOPS: u8 = 3;

async fn send_join_with_hops(
    leader_addr: &str,
    secret: &str,
    spec: &JoinRequestSpec,
    tls_client: Option<Arc<ClientConfig>>,
    allow_loopback: bool,
    hops: u8,
) -> Result<(String, Vec<JoinPeerInfo>), String> {
    let (msg, _read_budget) = authed_roundtrip_inner(
        leader_addr,
        secret,
        spec.node_id,
        tls_client.clone(),
        ControlMessage::JoinRequest {
            node_id: spec.node_id,
            control_addr: spec.control_addr.clone(),
            media_addr: spec.media_addr.clone(),
            proof: spec.proof.clone(),
        },
    )
    .await?;
    match msg {
        ControlMessage::JoinResponse {
            ok: true,
            cluster_id,
            peers,
            ..
        } => Ok((cluster_id, peers)),
        ControlMessage::JoinResponse {
            ok: false,
            message,
            peers,
            ..
        } if message.contains("forward_to_leader") => {
            if hops >= MAX_JOIN_FORWARD_HOPS {
                return Err(format!(
                    "join forward hop limit ({MAX_JOIN_FORWARD_HOPS}) exceeded: {message}"
                ));
            }
            let Some(leader) = peers.first() else {
                return Err(message);
            };
            if leader.control_addr == leader_addr {
                return Err(format!("join forward cycle at {leader_addr}"));
            }
            crate::cluster::security::validate_cluster_peer_addr(
                &leader.control_addr,
                allow_loopback,
            )
            .map_err(|reason| format!("join redirect target rejected: {reason}"))?;
            Box::pin(send_join_with_hops(
                &leader.control_addr,
                secret,
                spec,
                tls_client,
                allow_loopback,
                hops + 1,
            ))
            .await
        }
        ControlMessage::JoinResponse {
            ok: false, message, ..
        } => Err(message),
        _ => Err("unexpected join response".into()),
    }
}

/// Forward a join for `joiner_id` while authenticating as `local_id` (follower proxy).
pub async fn forward_join(
    leader_addr: &str,
    secret: &str,
    local_id: NodeId,
    joiner_id: NodeId,
    control_addr: String,
    media_addr: String,
    proof: String,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<(String, Vec<JoinPeerInfo>), String> {
    let (msg, _read_budget) = authed_roundtrip_inner(
        leader_addr,
        secret,
        local_id,
        tls_client,
        ControlMessage::JoinRequest {
            node_id: joiner_id,
            control_addr,
            media_addr,
            proof,
        },
    )
    .await?;
    match msg {
        ControlMessage::JoinResponse {
            ok: true,
            cluster_id,
            peers,
            ..
        } => Ok((cluster_id, peers)),
        ControlMessage::JoinResponse {
            ok: false, message, ..
        } => Err(message),
        _ => Err("unexpected join response".into()),
    }
}

pub async fn send_topology(
    peer_addr: &str,
    secret: &str,
    local_id: NodeId,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<(String, Vec<JoinPeerInfo>), String> {
    let (msg, _read_budget) = authed_roundtrip_inner(
        peer_addr,
        secret,
        local_id,
        tls_client,
        ControlMessage::TopologyReq,
    )
    .await?;
    match msg {
        ControlMessage::TopologyResp {
            ok: true,
            cluster_id,
            peers,
            ..
        } => Ok((cluster_id, peers)),
        ControlMessage::TopologyResp {
            ok: false, message, ..
        } => Err(message),
        _ => Err("unexpected topology response".into()),
    }
}

/// Round-trip budget for a single heartbeat.
///
/// A heartbeat opens a fresh TCP (and TLS) connection and then runs a
/// multi-message auth handshake, so one heartbeat costs several sequential
/// network round trips. A fixed 500 ms cap therefore dropped every heartbeat
/// on a link with more than ~70 ms RTT: the peer stopped refreshing
/// `last_seen`, was marked DOWN, lost its stream ownership and could cost the
/// cluster its quorum even though the link was healthy. Scale the budget with
/// the peer timeout ([`ClusterConfig::heartbeat_budget_timeout`]) instead, and keep it
/// comfortably below it so a peer that answers within the budget is never
/// marked DOWN and one slow peer cannot spend the whole window.
///
/// [`ClusterConfig::heartbeat_budget_timeout`]: super::config::ClusterConfig::heartbeat_budget_timeout
pub fn heartbeat_roundtrip_timeout(peer_timeout: Duration) -> Duration {
    // Half the peer timeout: the whole fan-out waits for its slowest peer, so
    // a single unreachable peer must not be able to consume the entire
    // budget and delay every other peer's heartbeat past it.
    (peer_timeout / 2)
        .max(Duration::from_millis(500))
        .min(ROUNDTRIP_TIMEOUT)
}

/// Default heartbeat interval assumed by [`send_heartbeat`] when the caller
/// does not know the cluster's configured interval. It matches the default
/// `CLUSTER_HEARTBEAT_MS` value.
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(500);

/// The payload of a cluster heartbeat.
///
/// Bundled into one value so the heartbeat helpers do not grow a parameter
/// per reported field.
pub(crate) struct HeartbeatPayload {
    pub health: String,
    pub load: f64,
    pub control_addr: String,
    pub media_addr: String,
    pub publishers: u64,
    pub players: u64,
    pub stream_players: Vec<(String, u64)>,
    pub viewer_players: Vec<(String, u64)>,
    pub node_name: Option<String>,
}

/// Send a heartbeat to a peer with the default round-trip budget.
///
/// The budget is derived from the default heartbeat interval; callers that
/// know the cluster's configured interval should use
/// [`send_heartbeat_with_timeout`] with
/// [`heartbeat_roundtrip_timeout`].
pub async fn send_heartbeat(
    peer_addr: &str,
    secret: &str,
    local_id: NodeId,
    health: &str,
    load: f64,
    control_addr: String,
    media_addr: String,
    publishers: u64,
    players: u64,
    stream_players: Vec<(String, u64)>,
    viewer_players: Vec<(String, u64)>,
    tls_client: Option<Arc<ClientConfig>>,
) {
    if let Err(e) = send_heartbeat_with_timeout(
        peer_addr,
        secret,
        local_id,
        HeartbeatPayload {
            health: health.to_string(),
            load,
            control_addr,
            media_addr,
            publishers,
            players,
            stream_players,
            viewer_players,
            node_name: None,
        },
        tls_client,
        heartbeat_roundtrip_timeout(default_peer_timeout(DEFAULT_HEARTBEAT_INTERVAL)),
    )
    .await
    {
        tracing::warn!(%peer_addr, error = %e, "cluster heartbeat failed");
    }
}

/// Send a heartbeat to a peer with an explicit round-trip budget.
///
/// Returns the failure reason (`Err`) instead of logging it: a peer that
/// stays unreachable must not log once per heartbeat interval, so the caller
/// decides how loudly to report the outcome.
pub(crate) async fn send_heartbeat_with_timeout(
    peer_addr: &str,
    secret: &str,
    local_id: NodeId,
    payload: HeartbeatPayload,
    tls_client: Option<Arc<ClientConfig>>,
    timeout: Duration,
) -> Result<(), String> {
    match tokio::time::timeout(timeout, async {
        authed_roundtrip_inner(
            peer_addr,
            secret,
            local_id,
            tls_client,
            ControlMessage::Heartbeat {
                node_id: local_id,
                health: payload.health,
                load: payload.load,
                control_addr: payload.control_addr,
                media_addr: payload.media_addr,
                publishers: payload.publishers,
                players: payload.players,
                stream_players: payload.stream_players,
                viewer_players: payload.viewer_players,
                node_name: payload.node_name,
            },
        )
        .await
    })
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(format!("timed out after {timeout:?}")),
    }
}

pub async fn send_session_count(
    peer_addr: &str,
    secret: &str,
    local_id: NodeId,
    stream_id: String,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<u64, String> {
    let (msg, _read_budget) = authed_roundtrip_inner(
        peer_addr,
        secret,
        local_id,
        tls_client,
        ControlMessage::SessionCountReq { stream_id },
    )
    .await?;
    match msg {
        ControlMessage::SessionCountResp { count } => Ok(count),
        ControlMessage::AdminErr { message } => Err(message),
        _ => Err("unexpected session count response".into()),
    }
}

pub async fn send_admin(
    peer_addr: &str,
    secret: &str,
    local_id: NodeId,
    msg: ControlMessage,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<(), String> {
    let (msg, _read_budget) =
        authed_roundtrip_inner(peer_addr, secret, local_id, tls_client, msg).await?;
    match msg {
        ControlMessage::AdminOk => Ok(()),
        ControlMessage::AdminErr { message } => Err(message),
        _ => Err("unexpected admin response".into()),
    }
}

pub async fn send_stats_proxy(
    peer_addr: &str,
    secret: &str,
    local_id: NodeId,
    stream_id: String,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<
    (
        serde_json::Value,
        Option<crate::cluster::security::InflightByteBudgetGuard>,
    ),
    String,
> {
    let (msg, read_budget) = authed_roundtrip_inner(
        peer_addr,
        secret,
        local_id,
        tls_client,
        ControlMessage::StatsProxyReq { stream_id },
    )
    .await?;
    match msg {
        // Keep the read-budget guard coupled to the returned body so a large
        // StatsProxyResp stays accounted for until the caller has consumed it.
        ControlMessage::StatsProxyResp { body } => Ok((body, read_budget)),
        ControlMessage::AdminErr { message } => Err(message),
        _ => Err("unexpected stats proxy response".into()),
    }
}

/// Forward a durable `ClusterCommand` to the current Raft leader over the control plane.
/// Failure to forward a client write to the leader, split by whether the
/// command could have reached the leader's Raft log.
#[derive(Debug)]
pub enum ClientWriteSendError {
    /// Connect, TLS or authentication failed before the command was sent.
    Undispatched(String),
    /// The command was written (or the write/flush may have partially
    /// succeeded), so the leader may still commit it.
    Dispatched(String),
}

impl ClientWriteSendError {
    pub fn into_message(self) -> String {
        match self {
            Self::Undispatched(message) | Self::Dispatched(message) => message,
        }
    }
}

/// Forward a client write and preserve the pre-send/ambiguous distinction for
/// callers that must reconcile a possibly-committed write.
pub async fn send_client_write_outcome(
    leader_addr: &str,
    secret: &str,
    local_id: NodeId,
    cmd: crate::cluster::command::ClusterCommand,
    proof: String,
    tls_client: Option<Arc<ClientConfig>>,
    deadline: tokio::time::Instant,
) -> Result<crate::cluster::command::ClusterResponse, ClientWriteSendError> {
    let req = serde_json::to_value(&cmd)
        .map_err(|e| ClientWriteSendError::Undispatched(e.to_string()))?;
    let msg = ControlMessage::ClientWrite { req, proof };
    // One deadline keeps a pre-send expiry undispatched and a sent write ambiguous.
    let mut stream = tokio::time::timeout_at(deadline, connect_raw(leader_addr, tls_client))
        .await
        .map_err(|_| {
            ClientWriteSendError::Undispatched(format!(
                "control connect to {leader_addr} timed out"
            ))
        })?
        .map_err(ClientWriteSendError::Undispatched)?;
    tokio::time::timeout_at(
        deadline,
        client_auth_handshake(&mut stream, secret, local_id),
    )
    .await
    .map_err(|_| ClientWriteSendError::Undispatched("control auth timed out".into()))?
    .map_err(|e| ClientWriteSendError::Undispatched(format!("control auth: {e}")))?;
    if tokio::time::Instant::now() >= deadline {
        return Err(ClientWriteSendError::Undispatched(
            "client write timed out before dispatch (control auth finished too late)".into(),
        ));
    }
    tokio::time::timeout_at(deadline, write_frame(&mut stream, &msg))
        .await
        .map_err(|_| ClientWriteSendError::Dispatched("client write send timed out".into()))?
        .map_err(|e| ClientWriteSendError::Dispatched(format!("client write send: {e}")))?;
    let (msg, _read_budget) = tokio::time::timeout_at(deadline, read_frame(&mut stream))
        .await
        .map_err(|_| ClientWriteSendError::Dispatched("client write response timed out".into()))?
        .map_err(|e| ClientWriteSendError::Dispatched(format!("client write response: {e}")))?;
    match msg {
        ControlMessage::ClientWriteResp(body) => {
            let ok = body.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
            if ok {
                let data = body.get("data").cloned().ok_or_else(|| {
                    ClientWriteSendError::Dispatched(
                        "client write response missing data".to_string(),
                    )
                })?;
                serde_json::from_value(data)
                    .map_err(|e| ClientWriteSendError::Dispatched(e.to_string()))
            } else {
                Err(ClientWriteSendError::Dispatched(
                    body.get("error")
                        .and_then(|v| v.as_str())
                        .unwrap_or("client write failed")
                        .to_string(),
                ))
            }
        }
        ControlMessage::AdminErr { message } => Err(ClientWriteSendError::Dispatched(message)),
        _ => Err(ClientWriteSendError::Dispatched(
            "unexpected client write response".into(),
        )),
    }
}

pub async fn send_client_write(
    leader_addr: &str,
    secret: &str,
    local_id: NodeId,
    cmd: crate::cluster::command::ClusterCommand,
    proof: String,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<crate::cluster::command::ClusterResponse, String> {
    send_client_write_outcome(
        leader_addr,
        secret,
        local_id,
        cmd,
        proof,
        tls_client,
        tokio::time::Instant::now() + crate::cluster::manager::RAFT_WRITE_TIMEOUT,
    )
    .await
    .map_err(ClientWriteSendError::into_message)
}

/// Forward an OpenRaft membership change to the current leader.
pub async fn send_change_membership(
    leader_addr: &str,
    secret: &str,
    local_id: NodeId,
    change: openraft::ChangeMembers<NodeId, BasicNode>,
    proof: String,
    tls_client: Option<Arc<ClientConfig>>,
) -> Result<(), String> {
    let req = serde_json::to_value(&change).map_err(|e| e.to_string())?;
    let (msg, _read_budget) = authed_roundtrip_inner(
        leader_addr,
        secret,
        local_id,
        tls_client,
        ControlMessage::ChangeMembership { req, proof },
    )
    .await?;
    match msg {
        ControlMessage::ChangeMembershipResp { ok: true, .. } => Ok(()),
        ControlMessage::ChangeMembershipResp { ok: false, message } => Err(message),
        ControlMessage::AdminErr { message } => Err(message),
        _ => Err("unexpected change membership response".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::command::{ClusterCommand, ClusterResponse};
    use crate::cluster::raft::{LogStore, StateMachineStore};
    use crate::db::Db;
    use openraft::async_runtime::WatchReceiver;
    use openraft::error::{Fatal, RaftError, Timeout};
    use openraft::network::RPCTypes;
    use openraft::{LogId, Vote};
    use openraft_legacy::network_v1::SnapshotMeta;
    use std::collections::BTreeSet;
    use std::net::Ipv4Addr;

    /// Build a join request spec for the client-helper tests.
    fn jreq(node_id: NodeId, control: &str, media: &str, proof: String) -> JoinRequestSpec {
        JoinRequestSpec {
            node_id,
            control_addr: control.into(),
            media_addr: media.into(),
            proof,
        }
    }

    #[tokio::test]
    async fn control_accept_backoff_survives_transient_errors() {
        control_accept_backoff(std::io::Error::from(std::io::ErrorKind::ConnectionAborted)).await;
        control_accept_backoff(std::io::Error::from(std::io::ErrorKind::Interrupted)).await;
    }

    #[test]
    fn preauth_budget_reserves_capacity_for_member_sources() {
        let budget = PreauthBudget::new();

        // Saturate the shared budget the way an unauthenticated flood would:
        // one held socket per distinct source address.
        let mut held = Vec::new();
        for i in 0..MAX_PREAUTH_CONN_INFLIGHT {
            let ip = IpAddr::V4(Ipv4Addr::new(198, 18, (i / 256) as u8, (i % 256) as u8));
            held.push(
                budget
                    .try_acquire(ip, false)
                    .unwrap_or_else(|| panic!("slot {i} must be available")),
            );
        }
        let intruder = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));
        assert!(
            budget.try_acquire(intruder, false).is_none(),
            "the shared budget must be exhausted"
        );

        // A configured member source is admitted from the reserved budget.
        let member = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));
        let member_slot = budget
            .try_acquire(member, true)
            .expect("member sources must not compete with the shared budget");
        assert!(budget.try_acquire(member, true).is_some());
        drop(member_slot);

        // Releasing one non-member slot restores exactly one non-member slot
        // without touching the reserved member budget.
        held.pop();
        let restored = budget
            .try_acquire(intruder, false)
            .expect("a released slot must be reusable");
        assert!(budget.try_acquire(intruder, false).is_none());
        let member_slot = budget
            .try_acquire(member, true)
            .expect("member capacity is independent of the shared budget");
        drop(restored);
        drop(member_slot);

        // Draining the flood restores the shared budget.
        drop(held);
        assert!(budget.try_acquire(intruder, false).is_some());
    }

    #[test]
    fn preauth_per_source_cap_applies_to_non_members_only() {
        let budget = PreauthBudget::new();
        let source = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10));
        let mut held = Vec::new();
        for _ in 0..MAX_PREAUTH_CONN_PER_IP {
            held.push(budget.try_acquire(source, false).expect("per-ip slot"));
        }
        assert!(budget.try_acquire(source, false).is_none());
        // Member traffic from the same address is not blocked by an
        // unauthenticated flood's per-source bucket.
        assert!(budget.try_acquire(source, true).is_some());
        drop(held);
        assert!(budget.try_acquire(source, false).is_some());
    }

    #[test]
    fn preauth_per_source_key_buckets_ipv6_by_64_and_maps_ipv4() {
        let v4: IpAddr = "192.0.2.1".parse().unwrap();
        assert_eq!(PreauthBudget::per_ip_key(v4), v4);
        // IPv4-mapped IPv6 must keep its IPv4 identity instead of collapsing
        // into the ::/64 bucket.
        let mapped: IpAddr = "::ffff:192.0.2.1".parse().unwrap();
        assert_eq!(PreauthBudget::per_ip_key(mapped), v4);
        let v6: IpAddr = "2001:db8::1".parse().unwrap();
        let bucket: IpAddr = "2001:db8::".parse().unwrap();
        assert_eq!(PreauthBudget::per_ip_key(v6), bucket);
        let same_bucket: IpAddr = "2001:db8::dead:beef".parse().unwrap();
        assert_eq!(PreauthBudget::per_ip_key(same_bucket), bucket);
    }

    #[tokio::test]
    async fn declared_length_above_max_frame_is_rejected() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(super::MAX_FRAME + 1).to_be_bytes());
        let mut reader: &[u8] = &bytes;

        let err = match read_budgeted_frame(&mut reader, false).await {
            Ok(_) => panic!("declared length above MAX_FRAME must be rejected"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("frame too large"), "{err}");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn oversized_snapshot_frame_is_rejected_before_budget_reservation() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&super::MAX_FRAME.to_be_bytes());
        let mut prefix = [b' '; 32];
        prefix[..15].copy_from_slice(b"{\"RaftSnapshot\"");
        bytes.extend_from_slice(&prefix);
        let mut reader: &[u8] = &bytes;

        let err = match read_budgeted_frame(&mut reader, false).await {
            Ok(_) => panic!("oversized snapshot frames must be capped"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("snapshot frame too large"),
            "{err}"
        );
    }

    /// Build a length-prefixed frame whose body is `json` preceded by enough
    /// JSON whitespace that the variant tag lands past the 32-byte peek, so the
    /// pre-decode classification is inconclusive.
    fn padded_frame_beyond_peek(json: &str, filler: usize) -> Vec<u8> {
        const LEAD: usize = 40;
        const {
            assert!(
                LEAD + 14 > 32,
                "the peek must be inconclusive for this helper to be meaningful"
            )
        };
        let body = format!("{}{json}{}", " ".repeat(LEAD), " ".repeat(filler));
        let payload = body.as_bytes();
        assert!(payload.len() as u32 > super::MAX_SNAPSHOT_FRAME);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn oversized_snapshot_frame_past_the_peek_window_is_capped_after_decode() {
        // A padded tag escapes the pre-decode peek, so the snapshot cap must
        // still be applied once the frame is decoded and the variant is known
        // for certain, otherwise the tag dodges MAX_SNAPSHOT_FRAME entirely.
        let json = "{\"RaftSnapshot\":{\"meta\":{\"last_log_id\":{\"term\":1,\"index\":0},\
                    \"last_applied\":null,\"last_applied_log_id\":null,\"snapshot_meta\":null,\
                    \"pending_request\":null,\"membership\":null}}}";
        let mut reader: &[u8] = &padded_frame_beyond_peek(json, super::MAX_SNAPSHOT_FRAME as usize);

        let err = match read_budgeted_frame(&mut reader, false).await {
            Ok(_) => panic!("an oversized snapshot must be capped past the peek window"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("snapshot frame too large"),
            "{err}"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn large_non_snapshot_response_past_the_peek_window_is_still_accepted() {
        // read_frame passes allow_large_non_snapshot = true so a peer may send a
        // StatsProxyResp up to MAX_FRAME. An inconclusive peek must not be
        // treated as proof of a snapshot, or such a response is rejected before
        // allow_large_non_snapshot is ever consulted.
        let json = format!(
            "{{\"StatsProxyResp\":{{\"body\":\"{}\"}}}}",
            "x".repeat(super::MAX_SNAPSHOT_FRAME as usize)
        );
        let mut reader: &[u8] = &padded_frame_beyond_peek(&json, 0);

        let (decoded, _budget) = read_budgeted_frame(&mut reader, true)
            .await
            .expect("a whitespace-padded large non-snapshot response must be accepted");
        assert!(matches!(decoded, ControlMessage::StatsProxyResp { .. }));
    }

    #[test]
    fn tls_server_name_from_bracketed_ipv6_authority() {
        let name = tls_server_name_from_addr("[2001:db8::1]:1940").expect("parse");
        assert_eq!(name.to_str(), "2001:db8::1");
    }

    #[test]
    fn tls_server_name_from_ipv4_socket_addr() {
        let name = tls_server_name_from_addr("203.0.113.5:1940").expect("parse");
        assert_eq!(name.to_str(), "203.0.113.5");
    }

    #[test]
    fn tls_server_name_from_hostnames_and_invalid_input() {
        assert_eq!(
            tls_server_name_from_addr("node-a.cluster:1940")
                .unwrap()
                .to_str(),
            "node-a.cluster"
        );
        assert_eq!(
            tls_server_name_from_addr("node-a.cluster")
                .unwrap()
                .to_str(),
            "node-a.cluster"
        );
        assert!(tls_server_name_from_addr("bad host!:1").is_err());
    }

    // ---- helpers -------------------------------------------------------

    const SECRET: &str = "test-cluster-secret-32-chars-min--";
    const GOOD_PROOF: &str = "good-proof";
    const WAIT: Duration = Duration::from_secs(10);

    fn test_ip(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, last))
    }

    fn tls_for(node: u64) -> (Arc<ServerConfig>, Arc<ClientConfig>) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir =
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cluster-tls");
        let cert = dir.join(format!("node{node}.pem"));
        let key = dir.join(format!("node{node}.key"));
        let ca = dir.join("ca.pem");
        (
            crate::cluster::security::build_server_tls(&cert, &key, &ca).unwrap(),
            crate::cluster::security::build_client_tls(&cert, &key, &ca).unwrap(),
        )
    }

    struct RaftNode {
        raft: Raft,
        _dir: tempfile::TempDir,
    }

    async fn raft_node(id: NodeId) -> RaftNode {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path().join("raft.db").to_str().unwrap()).unwrap());
        let cfg = openraft::Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            ..Default::default()
        }
        .validate()
        .unwrap();
        let raft = openraft::Raft::new(
            id,
            Arc::new(cfg),
            NetworkFactory::new(id, SECRET.into(), None),
            LogStore::new(Arc::clone(&db)),
            StateMachineStore::new(db).unwrap(),
        )
        .await
        .unwrap();
        RaftNode { raft, _dir: dir }
    }

    #[derive(Default)]
    struct Recorded {
        joins: Mutex<Vec<(NodeId, String, String)>>,
        heartbeats: Mutex<Vec<HeartbeatInfo>>,
        admin: Mutex<Vec<String>>,
    }

    struct Ctl {
        addr: String,
        rec: Arc<Recorded>,
    }

    /// Serve the real control plane on an ephemeral port. Members are 1–4;
    /// `GOOD_PROOF` is the only valid admin proof; joiner 66 is refused.
    async fn serve_ctl(
        raft: Raft,
        write_forward: Option<ClientWriteForwardCtx>,
        tls_server: Option<Arc<ServerConfig>>,
    ) -> Ctl {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let rec = Arc::new(Recorded::default());
        let r = Arc::clone(&rec);
        let on_join: JoinAcceptFn = Arc::new(move |id, ctrl, media, _proof| {
            r.joins.lock().push((id, ctrl.clone(), media));
            if id == 66 {
                return Err("join refused".into());
            }
            Ok((
                "cid".into(),
                vec![JoinPeerInfo {
                    node_id: 1,
                    control_addr: ctrl,
                    media_addr: String::new(),
                }],
            ))
        });
        let r = Arc::clone(&rec);
        let on_heartbeat = Arc::new(move |hb: HeartbeatInfo| r.heartbeats.lock().push(hb));
        let r = Arc::clone(&rec);
        let on_admin = Arc::new(move |msg: ControlMessage| {
            r.admin.lock().push(format!("{msg:?}"));
            match msg {
                ControlMessage::TopologyReq => ControlMessage::TopologyResp {
                    ok: true,
                    message: String::new(),
                    cluster_id: "cid".into(),
                    peers: Vec::new(),
                },
                ControlMessage::SessionCountReq { .. } => {
                    ControlMessage::SessionCountResp { count: 3 }
                }
                ControlMessage::AdminRemove { node_id: 99 } => ControlMessage::AdminErr {
                    message: "cannot remove".into(),
                },
                _ => ControlMessage::AdminOk,
            }
        });
        let on_stats = Arc::new(|sid: String| serde_json::json!({ "stream": sid }));
        let is_member: MembershipFn = Arc::new(|id| (1..=4).contains(&id));
        let verify: AdminProofFn = Arc::new(|proof, _payload| proof == GOOD_PROOF);
        tokio::spawn(serve_control_plane_listener(
            listener,
            SECRET.into(),
            100,
            raft,
            on_join,
            on_heartbeat,
            on_admin,
            on_stats,
            is_member,
            verify,
            write_forward,
            tls_server,
        ));
        Ctl { addr, rec }
    }

    /// Scripted control server: authenticates each connection and answers
    /// the single request with the next canned response.
    async fn fake_ctl(responses: Vec<ControlMessage>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            for resp in responses {
                let Ok((mut s, peer)) = listener.accept().await else {
                    return;
                };
                if server_auth_handshake(&mut s, peer.ip(), SECRET, 100, false, None)
                    .await
                    .is_err()
                {
                    continue;
                }
                let _ = read_control_frame(&mut s).await;
                let _ = write_frame(&mut s, &resp).await;
            }
        });
        addr
    }

    fn dead_addr() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    }

    fn set_token(token: &str) -> ClusterCommand {
        ClusterCommand::SetApiToken {
            token: token.into(),
        }
    }

    async fn wait_for_leader(raft: &Raft, leader: NodeId) {
        let mut m = raft.metrics();
        tokio::time::timeout(WAIT, async {
            loop {
                if m.borrow_watched().current_leader == Some(leader) {
                    return;
                }
                m.changed().await.unwrap();
            }
        })
        .await
        .expect("leader was never observed");
    }

    fn frame_bytes(msg: &ControlMessage) -> Vec<u8> {
        let body = serde_json::to_vec(msg).unwrap();
        let mut out = (body.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&body);
        out
    }

    // ---- framing ----------------------------------------------------------

    #[tokio::test]
    #[serial_test::serial]
    async fn frames_roundtrip_small_and_budgeted_sizes() {
        let (mut a, mut b) = tokio::io::duplex(1 << 16);
        write_frame(&mut a, &ControlMessage::TopologyReq)
            .await
            .unwrap();
        let (msg, guard) = read_frame(&mut b).await.unwrap();
        assert!(matches!(msg, ControlMessage::TopologyReq));
        assert!(guard.is_none(), "short frames are not budgeted");

        // > 256 KiB non-snapshot frames reserve the control budget.
        let big = ControlMessage::StatsProxyResp {
            body: serde_json::Value::String("x".repeat(300 * 1024)),
        };
        let bytes = frame_bytes(&big);
        let mut r: &[u8] = &bytes;
        let (_, guard) = read_control_frame(&mut r).await.unwrap();
        assert!(guard.is_some());

        // Snapshot-tagged frames use the snapshot budget.
        let snap = ControlMessage::RaftSnapshot(serde_json::Value::String("y".repeat(300 * 1024)));
        let bytes = frame_bytes(&snap);
        let mut r: &[u8] = &bytes;
        let (msg, guard) = read_control_frame(&mut r).await.unwrap();
        assert!(matches!(msg, ControlMessage::RaftSnapshot(_)));
        assert!(guard.is_some());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn oversized_non_snapshot_control_frame_rejected_unless_allowed() {
        // A frame just above the shared writer cap is rejected from its
        // declared length, before any body is read or budget is reserved.
        let declared = (MAX_FRAME as usize + 16) as u32;
        let bytes = declared.to_be_bytes().to_vec();
        let mut r: &[u8] = &bytes;
        let err = match read_control_frame(&mut r).await {
            Ok(_) => panic!("server-side reads must cap control frames at MAX_FRAME"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("frame too large"), "{err}");
        let mut r: &[u8] = &bytes;
        assert!(read_frame(&mut r).await.is_err());

        // The server-side control cap must match the writer cap: Raft log
        // entries are not chunked, so a smaller read cap made a >8 MiB entry
        // committed on the leader unreplicable to every learner. (Reading a
        // real multi-MiB frame here would contend with the shared read budget
        // other tests hold in parallel.)
        assert_eq!(MAX_CONTROL_FRAME, MAX_FRAME);
        let small = ControlMessage::StatsProxyResp {
            body: serde_json::Value::String("z".repeat(4096)),
        };
        let bytes = frame_bytes(&small);
        let mut r: &[u8] = &bytes;
        assert!(read_control_frame(&mut r).await.is_ok());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn malformed_truncated_and_over_budget_frames_error() {
        let mut bytes = 8u32.to_be_bytes().to_vec();
        bytes.extend_from_slice(b"notjson!");
        let mut r: &[u8] = &bytes;
        assert!(read_control_frame(&mut r).await.is_err());

        let mut bytes = 100u32.to_be_bytes().to_vec();
        bytes.extend_from_slice(&[b'{'; 40]);
        let mut r: &[u8] = &bytes;
        assert!(read_control_frame(&mut r).await.is_err());

        // Exhaust the control budget, then a budgeted read must fail fast.
        let hold = crate::cluster::security::try_reserve_inflight_bytes(
            &CONTROL_READ_BYTES_INFLIGHT,
            MAX_CONTROL_READ_BYTES_INFLIGHT,
            MAX_CONTROL_READ_BYTES_INFLIGHT - CONTROL_READ_BYTES_INFLIGHT.load(Ordering::Acquire),
        )
        .unwrap();
        let big = ControlMessage::StatsProxyResp {
            body: serde_json::Value::String("x".repeat(300 * 1024)),
        };
        let bytes = frame_bytes(&big);
        let mut r: &[u8] = &bytes;
        let err = match read_control_frame(&mut r).await {
            Ok(_) => panic!("budget must be enforced"),
            Err(e) => e,
        };
        drop(hold);
        assert!(err.to_string().contains("budget exceeded"), "{err}");

        // Auth frames are capped at MAX_AUTH_FRAME.
        let mut bytes = (MAX_AUTH_FRAME + 1).to_be_bytes().to_vec();
        bytes.extend_from_slice(&[0; 16]);
        let mut r: &[u8] = &bytes;
        let err = read_auth_frame(&mut r).await.unwrap_err();
        assert!(err.to_string().contains("too large"), "{err}");
    }

    // ---- handshakes ---------------------------------------------------------

    #[tokio::test]
    #[serial_test::serial]
    async fn server_auth_handshake_rejects_bad_clients() {
        // Rate-limited source.
        let ip = test_ip(60);
        for _ in 0..10 {
            crate::cluster::security::record_cluster_auth_failure(ip);
        }
        let (mut c, mut s) = tokio::io::duplex(1 << 16);
        assert!(
            server_auth_handshake(&mut s, ip, SECRET, 1, false, None)
                .await
                .is_err()
        );
        assert!(matches!(
            read_auth_frame(&mut c).await.unwrap(),
            ControlMessage::AuthFail
        ));
        crate::cluster::security::clear_cluster_auth_failures(ip);

        // Wrong first message.
        let (mut c, mut s) = tokio::io::duplex(1 << 16);
        let server = tokio::spawn(async move {
            server_auth_handshake(&mut s, test_ip(61), SECRET, 1, false, None).await
        });
        let _ = read_auth_frame(&mut c).await.unwrap();
        write_frame(&mut c, &ControlMessage::TopologyReq)
            .await
            .unwrap();
        assert!(matches!(
            read_auth_frame(&mut c).await.unwrap(),
            ControlMessage::AuthFail
        ));
        assert!(server.await.unwrap().is_err());

        // Wrong secret (client helper sees AuthFail).
        let (mut c, mut s) = tokio::io::duplex(1 << 16);
        let server = tokio::spawn(async move {
            server_auth_handshake(&mut s, test_ip(61), SECRET, 1, false, None).await
        });
        let err = client_auth_handshake(&mut c, "wrong-secret", 2)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("auth failed"), "{err}");
        assert!(server.await.unwrap().is_err());

        // mTLS identity mismatch.
        let (mut c, mut s) = tokio::io::duplex(1 << 16);
        let server = tokio::spawn(async move {
            server_auth_handshake(&mut s, test_ip(62), SECRET, 1, true, Some(3)).await
        });
        let _ = client_auth_handshake(&mut c, SECRET, 2).await;
        let err = server.await.unwrap().unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");

        // Success.
        let (mut c, mut s) = tokio::io::duplex(1 << 16);
        let server = tokio::spawn(async move {
            server_auth_handshake(&mut s, test_ip(63), SECRET, 1, true, Some(2)).await
        });
        client_auth_handshake(&mut c, SECRET, 2).await.unwrap();
        assert_eq!(server.await.unwrap().unwrap(), 2);

        // Client: server does not start with a challenge.
        let (mut c, mut s) = tokio::io::duplex(1 << 16);
        write_frame(&mut s, &ControlMessage::AdminOk).await.unwrap();
        let err = client_auth_handshake(&mut c, SECRET, 2).await.unwrap_err();
        assert!(err.to_string().contains("AuthChallenge"), "{err}");
    }

    // ---- served control plane: admin / topology / heartbeat ----------------

    #[tokio::test]
    #[serial_test::serial]
    async fn control_plane_dispatches_member_requests() {
        let node = raft_node(100).await;
        let ctl = serve_ctl(node.raft.clone(), None, None).await;

        let (cid, peers) = send_topology(&ctl.addr, SECRET, 1, None).await.unwrap();
        assert_eq!(cid, "cid");
        assert!(peers.is_empty());
        // Non-members are refused (the server closes without a response).
        assert!(send_topology(&ctl.addr, SECRET, 9, None).await.is_err());

        assert_eq!(
            send_session_count(&ctl.addr, SECRET, 1, "s".into(), None)
                .await
                .unwrap(),
            3
        );

        let (body, _guard) = send_stats_proxy(&ctl.addr, SECRET, 1, "s1".into(), None)
            .await
            .unwrap();
        assert_eq!(body["stream"], "s1");
        assert!(
            send_stats_proxy(&ctl.addr, SECRET, 9, "s1".into(), None)
                .await
                .is_err()
        );

        for msg in [
            ControlMessage::AdminDrain {
                node_id: 2,
                proof: GOOD_PROOF.into(),
            },
            ControlMessage::AdminResume {
                node_id: 2,
                proof: GOOD_PROOF.into(),
            },
            ControlMessage::AdminRemove { node_id: 3 },
            ControlMessage::DrainStream {
                stream_id: "s".into(),
            },
            ControlMessage::RevokeViewer {
                viewer_id: "v".into(),
            },
        ] {
            send_admin(&ctl.addr, SECRET, 1, msg, None).await.unwrap();
        }
        assert_eq!(ctl.rec.admin.lock().len(), 7);

        let err = send_admin(
            &ctl.addr,
            SECRET,
            1,
            ControlMessage::AdminRemove { node_id: 99 },
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err, "cannot remove");
        for bad in [
            ControlMessage::AdminDrain {
                node_id: 2,
                proof: "bad".into(),
            },
            ControlMessage::AdminResume {
                node_id: 2,
                proof: "bad".into(),
            },
        ] {
            assert!(send_admin(&ctl.addr, SECRET, 1, bad, None).await.is_err());
        }
        assert!(
            send_admin(
                &ctl.addr,
                SECRET,
                9,
                ControlMessage::DrainStream {
                    stream_id: "s".into()
                },
                None
            )
            .await
            .is_err()
        );
        // Messages that are not requests get an explicit "unsupported".
        let err = send_admin(&ctl.addr, SECRET, 1, ControlMessage::AdminOk, None)
            .await
            .unwrap_err();
        assert_eq!(err, "unsupported");

        // Heartbeats are bound to the authenticated member identity.
        assert!(
            send_heartbeat_with_timeout(
                &ctl.addr,
                SECRET,
                2,
                HeartbeatPayload {
                    health: "healthy".into(),
                    load: 0.5,
                    control_addr: "c".into(),
                    media_addr: "m".into(),
                    publishers: 1,
                    players: 2,
                    stream_players: vec![("s".into(), 2)],
                    viewer_players: vec![("v".into(), 1)],
                    node_name: Some("fra-1".into()),
                },
                None,
                heartbeat_roundtrip_timeout(default_peer_timeout(Duration::from_millis(500))),
            )
            .await
            .is_ok()
        );
        assert!(
            send_heartbeat_with_timeout(
                &ctl.addr,
                SECRET,
                9,
                HeartbeatPayload {
                    health: "healthy".into(),
                    load: 0.5,
                    control_addr: String::new(),
                    media_addr: String::new(),
                    publishers: 0,
                    players: 0,
                    stream_players: Vec::new(),
                    viewer_players: Vec::new(),
                    node_name: None,
                },
                None,
                heartbeat_roundtrip_timeout(default_peer_timeout(Duration::from_millis(500))),
            )
            .await
            .is_err()
        );
        {
            let hbs = ctl.rec.heartbeats.lock();
            assert_eq!(hbs.len(), 1);
            assert_eq!(hbs[0].node_id, 2);
            assert_eq!(hbs[0].players, 2);
            assert_eq!(hbs[0].stream_players, vec![("s".to_string(), 2)]);
            assert_eq!(hbs[0].node_name.as_deref(), Some("fra-1"));
        }

        // Wrong secret: the client reports an auth failure.
        let err = send_topology(&ctl.addr, "wrong-secret", 1, None)
            .await
            .unwrap_err();
        assert!(err.contains("auth failed"), "{err}");
        crate::cluster::security::clear_cluster_auth_failures(IpAddr::V4(Ipv4Addr::LOCALHOST));

        // Nothing listening: reported as a connect error.
        let err = send_topology(&dead_addr(), SECRET, 1, None)
            .await
            .unwrap_err();
        assert!(err.contains("connect"), "{err}");
        node.raft.shutdown().await.unwrap();
    }

    /// The round-trip budget scales with the configured heartbeat interval and
    /// stays below the health tracker's miss limit, so a peer that answers
    /// within the budget is never marked DOWN.
    #[test]
    fn heartbeat_roundtrip_budget_scales_with_the_interval() {
        for heartbeat in [
            Duration::from_millis(200),
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(5),
        ] {
            let miss_limit = default_peer_timeout(heartbeat);
            let budget = heartbeat_roundtrip_timeout(miss_limit);
            assert!(
                budget < miss_limit,
                "the budget {budget:?} must stay below the miss limit {miss_limit:?}"
            );
            assert!(
                budget >= Duration::from_millis(500),
                "the budget {budget:?} must not drop below the 500 ms floor"
            );
            assert!(
                budget <= ROUNDTRIP_TIMEOUT,
                "the budget {budget:?} must not exceed the hard round-trip cap"
            );
        }
        // A longer interval buys a longer budget.
        assert!(
            heartbeat_roundtrip_timeout(default_peer_timeout(Duration::from_secs(2)))
                > heartbeat_roundtrip_timeout(default_peer_timeout(Duration::from_millis(500)))
        );
    }

    /// A control server that accepts the connection and never answers, so the
    /// caller's round-trip budget is what ends the exchange.
    async fn silent_ctl() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _peer)) = listener.accept().await {
                held.push(s);
            }
        });
        addr
    }

    /// A heartbeat payload with the reported counters left at zero.
    fn heartbeat_payload() -> HeartbeatPayload {
        HeartbeatPayload {
            health: "healthy".into(),
            load: 0.5,
            control_addr: "c".into(),
            media_addr: "m".into(),
            publishers: 0,
            players: 0,
            stream_players: Vec::new(),
            viewer_players: Vec::new(),
            node_name: None,
        }
    }

    /// The heartbeat outcome is reported to the caller: a peer that answers
    /// succeeds, an unreachable peer fails, and a peer that never answers hits
    /// the round-trip budget.
    #[tokio::test]
    #[serial_test::serial]
    async fn heartbeat_reports_success_failure_and_timeout() {
        let addr = fake_ctl(vec![ControlMessage::AdminOk]).await;
        assert!(
            send_heartbeat_with_timeout(
                &addr,
                SECRET,
                1,
                heartbeat_payload(),
                None,
                heartbeat_roundtrip_timeout(default_peer_timeout(Duration::from_millis(500))),
            )
            .await
            .is_ok()
        );

        // Nothing is listening: the failure is reported, not swallowed.
        let err = send_heartbeat_with_timeout(
            &dead_addr(),
            SECRET,
            1,
            heartbeat_payload(),
            None,
            heartbeat_roundtrip_timeout(default_peer_timeout(Duration::from_millis(500))),
        )
        .await
        .unwrap_err();
        assert!(err.contains("connect"), "{err}");

        // The peer never answers: the round-trip budget ends the exchange.
        let silent = silent_ctl().await;
        let err = send_heartbeat_with_timeout(
            &silent,
            SECRET,
            1,
            heartbeat_payload(),
            None,
            Duration::from_millis(200),
        )
        .await
        .unwrap_err();
        assert!(err.contains("timed out"), "{err}");

        // The public wrapper reports the failure instead of propagating it.
        send_heartbeat(
            &dead_addr(),
            SECRET,
            1,
            "healthy",
            0.5,
            "c".into(),
            "m".into(),
            0,
            0,
            Vec::new(),
            Vec::new(),
            None,
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn control_plane_join_flow() {
        let node = raft_node(100).await;
        let ctl = serve_ctl(node.raft.clone(), None, None).await;

        let err = send_join(
            &ctl.addr,
            SECRET,
            jreq(5, "c", "m", String::new()),
            None,
            true,
        )
        .await
        .unwrap_err();
        assert!(err.contains("CLUSTER_JOIN_PROOF"), "{err}");

        let (cid, peers) = send_join(
            &ctl.addr,
            SECRET,
            jreq(5, "c5", "m5", GOOD_PROOF.into()),
            None,
            true,
        )
        .await
        .unwrap();
        assert_eq!(cid, "cid");
        assert_eq!(peers[0].control_addr, "c5");
        assert_eq!(
            ctl.rec.joins.lock()[0],
            (5, "c5".to_string(), "m5".to_string())
        );

        // Invalid proof: server drops the connection.
        assert!(
            send_join(
                &ctl.addr,
                SECRET,
                jreq(5, "c", "m", "bad".into()),
                None,
                true,
            )
            .await
            .is_err()
        );
        // Join callback refusal is surfaced verbatim.
        let err = send_join(
            &ctl.addr,
            SECRET,
            jreq(66, "c", "m", GOOD_PROOF.into()),
            None,
            true,
        )
        .await
        .unwrap_err();
        assert_eq!(err, "join refused");

        // A member may proxy a join for another node; a non-member may not.
        let (cid, _) = forward_join(
            &ctl.addr,
            SECRET,
            2,
            7,
            "c7".into(),
            "m7".into(),
            GOOD_PROOF.into(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(cid, "cid");
        assert!(
            forward_join(
                &ctl.addr,
                SECRET,
                8,
                7,
                "c7".into(),
                "m7".into(),
                GOOD_PROOF.into(),
                None
            )
            .await
            .is_err()
        );
        let err = forward_join(
            &ctl.addr,
            SECRET,
            2,
            66,
            "c".into(),
            "m".into(),
            GOOD_PROOF.into(),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err, "join refused");
        node.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn control_plane_over_mutual_tls() {
        let node = raft_node(100).await;
        let (server_cfg, _) = tls_for(2);
        let (_, client_cfg) = tls_for(1);
        let ctl = serve_ctl(node.raft.clone(), None, Some(server_cfg)).await;
        let addr = ctl.addr.clone();

        // Cert identity lrtmp2-node-1 matches the claimed node id.
        let (cid, _) = send_topology(&addr, SECRET, 1, Some(Arc::clone(&client_cfg)))
            .await
            .unwrap();
        assert_eq!(cid, "cid");
        // Claiming another node id with node 1's certificate is rejected.
        assert!(
            send_topology(&addr, SECRET, 3, Some(Arc::clone(&client_cfg)))
                .await
                .is_err()
        );
        // Plaintext against a TLS listener fails the handshake.
        assert!(send_topology(&addr, SECRET, 1, None).await.is_err());
        node.raft.shutdown().await.unwrap();
    }

    // ---- client helpers against scripted responses --------------------------

    #[tokio::test]
    #[serial_test::serial]
    async fn join_follows_forward_to_leader_redirects() {
        let leader = fake_ctl(vec![ControlMessage::JoinResponse {
            ok: true,
            message: String::new(),
            cluster_id: "cid".into(),
            peers: Vec::new(),
        }])
        .await;
        let follower = fake_ctl(vec![ControlMessage::JoinResponse {
            ok: false,
            message: "forward_to_leader".into(),
            cluster_id: String::new(),
            peers: vec![JoinPeerInfo {
                node_id: 1,
                control_addr: leader.clone(),
                media_addr: String::new(),
            }],
        }])
        .await;
        let (cid, _) = send_join(&follower, SECRET, jreq(5, "c", "m", "p".into()), None, true)
            .await
            .unwrap();
        assert_eq!(cid, "cid");

        // Redirect without a leader hint.
        let no_hint = fake_ctl(vec![ControlMessage::JoinResponse {
            ok: false,
            message: "forward_to_leader: unknown".into(),
            cluster_id: String::new(),
            peers: Vec::new(),
        }])
        .await;
        let err = send_join(&no_hint, SECRET, jreq(5, "c", "m", "p".into()), None, true)
            .await
            .unwrap_err();
        assert!(err.contains("forward_to_leader"), "{err}");

        // Redirect back to itself.
        let cyc = fake_ctl_redirect_to_self().await;
        let err = send_join(&cyc, SECRET, jreq(5, "c", "m", "p".into()), None, true)
            .await
            .unwrap_err();
        assert!(err.contains("cycle"), "{err}");

        // Endless redirects between two nodes hit the hop limit.
        let (a, b) = fake_ctl_ping_pong().await;
        assert_ne!(a, b);
        let err = send_join(&a, SECRET, jreq(5, "c", "m", "p".into()), None, true)
            .await
            .unwrap_err();
        assert!(err.contains("hop limit"), "{err}");

        // A redirect target is validated too: a loopback leader is refused when
        // loopback peers are not allowed, closing the redirect SSRF path.
        let redirect_leader = fake_ctl(vec![ControlMessage::JoinResponse {
            ok: true,
            message: String::new(),
            cluster_id: "cid".into(),
            peers: Vec::new(),
        }])
        .await;
        let redirect_follower = fake_ctl(vec![ControlMessage::JoinResponse {
            ok: false,
            message: "forward_to_leader".into(),
            cluster_id: String::new(),
            peers: vec![JoinPeerInfo {
                node_id: 1,
                control_addr: redirect_leader.clone(),
                media_addr: String::new(),
            }],
        }])
        .await;
        let err = send_join(
            &redirect_follower,
            SECRET,
            jreq(5, "c", "m", "p".into()),
            None,
            false,
        )
        .await
        .unwrap_err();
        assert!(err.contains("join redirect target rejected"), "{err}");

        // Unexpected response type.
        let odd = fake_ctl(vec![ControlMessage::AdminOk, ControlMessage::AdminOk]).await;
        let err = send_join(&odd, SECRET, jreq(5, "c", "m", "p".into()), None, true)
            .await
            .unwrap_err();
        assert_eq!(err, "unexpected join response");
        let err = forward_join(&odd, SECRET, 2, 5, "c".into(), "m".into(), "p".into(), None)
            .await
            .unwrap_err();
        assert_eq!(err, "unexpected join response");
    }

    /// A fake node whose join answer redirects to its own address.
    async fn fake_ctl_redirect_to_self() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let resp = ControlMessage::JoinResponse {
            ok: false,
            message: "forward_to_leader".into(),
            cluster_id: String::new(),
            peers: vec![JoinPeerInfo {
                node_id: 1,
                control_addr: addr.clone(),
                media_addr: String::new(),
            }],
        };
        serve_fake(listener, vec![resp]);
        addr
    }

    /// Two fake nodes that redirect joins to each other forever.
    async fn fake_ctl_ping_pong() -> (String, String) {
        let la = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lb = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = la.local_addr().unwrap().to_string();
        let b = lb.local_addr().unwrap().to_string();
        let redirect = |to: &str| ControlMessage::JoinResponse {
            ok: false,
            message: "forward_to_leader".into(),
            cluster_id: String::new(),
            peers: vec![JoinPeerInfo {
                node_id: 1,
                control_addr: to.to_string(),
                media_addr: String::new(),
            }],
        };
        serve_fake(la, vec![redirect(&b), redirect(&b), redirect(&b)]);
        serve_fake(lb, vec![redirect(&a), redirect(&a), redirect(&a)]);
        (a, b)
    }

    fn serve_fake(listener: TcpListener, responses: Vec<ControlMessage>) {
        tokio::spawn(async move {
            for resp in responses {
                let Ok((mut s, peer)) = listener.accept().await else {
                    return;
                };
                if server_auth_handshake(&mut s, peer.ip(), SECRET, 100, false, None)
                    .await
                    .is_ok()
                {
                    let _ = read_control_frame(&mut s).await;
                    let _ = write_frame(&mut s, &resp).await;
                }
            }
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn client_helpers_map_error_and_unexpected_responses() {
        let admin_err = || ControlMessage::AdminErr {
            message: "nope".into(),
        };
        let addr = fake_ctl(vec![
            ControlMessage::TopologyResp {
                ok: false,
                message: "not ready".into(),
                cluster_id: String::new(),
                peers: Vec::new(),
            },
            ControlMessage::AdminOk,
            admin_err(),
            ControlMessage::AdminOk,
            ControlMessage::SessionCountReq {
                stream_id: String::new(),
            },
            admin_err(),
            ControlMessage::AdminOk,
            admin_err(),
            ControlMessage::AdminOk,
            ControlMessage::ClientWriteResp(serde_json::json!({ "ok": true })),
            ControlMessage::ClientWriteResp(serde_json::json!({ "ok": false, "error": "e1" })),
            ControlMessage::ClientWriteResp(serde_json::json!({ "ok": false })),
            ControlMessage::ClientWriteResp(serde_json::json!({ "ok": true, "data": 5 })),
            ControlMessage::ChangeMembershipResp {
                ok: false,
                message: "cm".into(),
            },
            admin_err(),
            ControlMessage::AdminOk,
        ])
        .await;

        assert_eq!(
            send_topology(&addr, SECRET, 1, None).await.unwrap_err(),
            "not ready"
        );
        assert_eq!(
            send_topology(&addr, SECRET, 1, None).await.unwrap_err(),
            "unexpected topology response"
        );
        assert_eq!(
            send_session_count(&addr, SECRET, 1, "s".into(), None)
                .await
                .unwrap_err(),
            "nope"
        );
        assert_eq!(
            send_session_count(&addr, SECRET, 1, "s".into(), None)
                .await
                .unwrap_err(),
            "unexpected session count response"
        );
        assert_eq!(
            send_admin(&addr, SECRET, 1, ControlMessage::TopologyReq, None)
                .await
                .unwrap_err(),
            "unexpected admin response"
        );
        assert_eq!(
            send_stats_proxy(&addr, SECRET, 1, "s".into(), None)
                .await
                .err()
                .unwrap(),
            "nope"
        );
        assert_eq!(
            send_stats_proxy(&addr, SECRET, 1, "s".into(), None)
                .await
                .err()
                .unwrap(),
            "unexpected stats proxy response"
        );
        let cw = || send_client_write(&addr, SECRET, 1, set_token("t"), "p".into(), None);
        assert_eq!(cw().await.unwrap_err(), "nope");
        assert_eq!(cw().await.unwrap_err(), "unexpected client write response");
        assert_eq!(
            cw().await.unwrap_err(),
            "client write response missing data"
        );
        assert_eq!(cw().await.unwrap_err(), "e1");
        assert_eq!(cw().await.unwrap_err(), "client write failed");
        assert!(cw().await.is_err(), "undecodable data must be an error");
        let cm = || {
            send_change_membership(
                &addr,
                SECRET,
                1,
                openraft::ChangeMembers::AddVoterIds(BTreeSet::from([2])),
                "p".into(),
                None,
            )
        };
        assert_eq!(cm().await.unwrap_err(), "cm");
        assert_eq!(cm().await.unwrap_err(), "nope");
        assert_eq!(
            cm().await.unwrap_err(),
            "unexpected change membership response"
        );
    }

    // ---- raft RPC transport -------------------------------------------------

    fn vote_req() -> VoteRequest<TypeConfig> {
        VoteRequest::new(Vote::new(1, 7), None)
    }

    fn append_req() -> AppendEntriesRequest<TypeConfig> {
        AppendEntriesRequest {
            vote: Vote::new_committed(1, 7),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        }
    }

    fn snapshot_req() -> InstallSnapshotRequest<TypeConfig> {
        InstallSnapshotRequest {
            vote: Vote::new_committed(1, 7),
            meta: SnapshotMeta {
                last_log_id: Some(LogId::new(
                    openraft::impls::leader_id_adv::LeaderId {
                        term: 1,
                        node_id: 7,
                    },
                    0,
                )),
                last_membership: Default::default(),
                snapshot_id: "snap-1".into(),
            },
            offset: 0,
            data: Vec::new(),
            done: false,
        }
    }

    async fn client_for(addr: &str) -> NetworkConnection {
        let mut factory = NetworkFactory::new(7, SECRET.into(), None);
        factory.upsert_node(1, addr.to_string());
        assert_eq!(factory.nodes.read().get(&1).unwrap().addr, addr);
        factory
            .new_client(
                1,
                &BasicNode {
                    addr: addr.to_string(),
                },
            )
            .await
            .into_inner()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn raft_rpcs_roundtrip_through_control_plane() {
        let node = raft_node(100).await;
        let ctl = serve_ctl(node.raft.clone(), None, None).await;
        let mut conn = client_for(&ctl.addr).await;
        let opt = RPCOption::new(Duration::from_secs(5));

        let v = conn.vote(vote_req(), opt.clone()).await.unwrap();
        assert!(v.vote_granted, "an idle node grants a higher-term vote");
        conn.append_entries(append_req(), opt.clone())
            .await
            .unwrap();
        let snap = conn.install_snapshot(snapshot_req(), opt.clone()).await;
        assert!(snap.is_ok(), "{snap:?}");

        // A dead target is reported as unreachable for every RPC kind.
        let mut dead = client_for(&dead_addr()).await;
        assert!(matches!(
            dead.vote(vote_req(), opt.clone()).await,
            Err(RPCError::Unreachable(_))
        ));
        assert!(matches!(
            dead.append_entries(append_req(), opt.clone()).await,
            Err(RPCError::Unreachable(_))
        ));
        assert!(matches!(
            dead.install_snapshot(snapshot_req(), opt).await,
            Err(RPCError::Unreachable(_))
        ));
        node.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn raft_rpcs_map_remote_errors_and_bad_payloads() {
        let fatal = || RaftError::<TypeConfig>::Fatal(Fatal::Stopped);
        let remote_append =
            serde_json::to_value(Err::<AppendEntriesResponse<TypeConfig>, _>(fatal())).unwrap();
        let remote_vote =
            serde_json::to_value(Err::<VoteResponse<TypeConfig>, _>(fatal())).unwrap();
        let remote_snap = serde_json::to_value(Err::<
            InstallSnapshotResponse<TypeConfig>,
            RaftError<TypeConfig, InstallSnapshotError>,
        >(RaftError::Fatal(Fatal::Stopped)))
        .unwrap();
        let junk = serde_json::json!({"junk": true});
        let addr = fake_ctl(vec![
            ControlMessage::RaftAppendResp(remote_append),
            ControlMessage::RaftAppendResp(junk.clone()),
            ControlMessage::AdminOk,
            ControlMessage::RaftVoteResp(remote_vote),
            ControlMessage::RaftVoteResp(junk.clone()),
            ControlMessage::AdminOk,
            ControlMessage::RaftSnapshotResp(remote_snap),
            ControlMessage::RaftSnapshotResp(junk),
            ControlMessage::AdminOk,
        ])
        .await;
        let mut conn = client_for(&addr).await;
        let opt = RPCOption::new(Duration::from_secs(5));

        assert!(matches!(
            conn.append_entries(append_req(), opt.clone()).await,
            Err(RPCError::RemoteError(_))
        ));
        assert!(matches!(
            conn.append_entries(append_req(), opt.clone()).await,
            Err(RPCError::Network(_))
        ));
        assert!(matches!(
            conn.append_entries(append_req(), opt.clone()).await,
            Err(RPCError::Network(_))
        ));
        assert!(matches!(
            conn.vote(vote_req(), opt.clone()).await,
            Err(RPCError::RemoteError(_))
        ));
        assert!(matches!(
            conn.vote(vote_req(), opt.clone()).await,
            Err(RPCError::Network(_))
        ));
        assert!(matches!(
            conn.vote(vote_req(), opt.clone()).await,
            Err(RPCError::Network(_))
        ));
        assert!(matches!(
            conn.install_snapshot(snapshot_req(), opt.clone()).await,
            Err(RPCError::RemoteError(_))
        ));
        assert!(matches!(
            conn.install_snapshot(snapshot_req(), opt.clone()).await,
            Err(RPCError::Network(_))
        ));
        assert!(matches!(
            conn.install_snapshot(snapshot_req(), opt).await,
            Err(RPCError::Network(_))
        ));
    }

    #[tokio::test]
    async fn roundtrip_hard_deadline_and_transport_error_mapping() {
        // A listener that accepts but never speaks: the hard deadline fires
        // and is reported as a network error (not unreachable).
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = silent.local_addr().unwrap().to_string();
        let mut conn = client_for(&addr).await;
        let err = conn
            .roundtrip(
                ControlMessage::TopologyReq,
                Some(Duration::from_millis(100)),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, RPCError::Network(_)), "{err:?}");
        drop(silent);

        let timeout: typ::RPCError = RPCError::Timeout(Timeout {
            action: RPCTypes::Vote,
            id: 1,
            target: 2,
            timeout: Duration::from_millis(1),
        });
        assert!(matches!(
            map_rpc_transport_err::<InstallSnapshotError>(timeout),
            RPCError::Timeout(_)
        ));
        let remote: typ::RPCError =
            RPCError::RemoteError(RemoteError::new(2, RaftError::Fatal(Fatal::Stopped)));
        assert!(matches!(
            map_rpc_transport_err::<InstallSnapshotError>(remote),
            RPCError::Network(_)
        ));
        let net: typ::RPCError = RPCError::Network(NetworkError::new(&std::io::Error::other("x")));
        assert!(matches!(
            map_rpc_transport_err::<InstallSnapshotError>(net),
            RPCError::Network(_)
        ));
    }

    // ---- client writes and membership changes -------------------------------

    #[tokio::test]
    #[serial_test::serial]
    async fn client_write_and_membership_on_uninitialized_node() {
        let node = raft_node(100).await;
        // No forward context: a follower without a leader drops the request.
        let ctl = serve_ctl(node.raft.clone(), None, None).await;
        assert!(
            send_client_write(
                &ctl.addr,
                SECRET,
                1,
                set_token("t"),
                GOOD_PROOF.into(),
                None
            )
            .await
            .is_err()
        );
        // Bad proof / non-member are refused before touching Raft.
        assert!(
            send_client_write(&ctl.addr, SECRET, 1, set_token("t"), "bad".into(), None)
                .await
                .is_err()
        );
        assert!(
            send_client_write(
                &ctl.addr,
                SECRET,
                9,
                set_token("t"),
                GOOD_PROOF.into(),
                None
            )
            .await
            .is_err()
        );
        // Undecodable command body.
        let err = authed_roundtrip_inner(
            &ctl.addr,
            SECRET,
            1,
            None,
            ControlMessage::ClientWrite {
                req: serde_json::json!({"NotACommand": 1}),
                proof: GOOD_PROOF.into(),
            },
        )
        .await;
        assert!(err.is_err());

        // With a forward context but no known leader the error is reported.
        let fwd = ClientWriteForwardCtx {
            secret: SECRET.into(),
            local_id: 100,
            meta: Arc::new(ClusterMeta::new()),
            tls_client: None,
        };
        let ctl2 = serve_ctl(node.raft.clone(), Some(fwd), None).await;
        let err = send_client_write(
            &ctl2.addr,
            SECRET,
            1,
            set_token("t"),
            GOOD_PROOF.into(),
            None,
        )
        .await
        .unwrap_err();
        assert!(err.contains("no leader"), "{err}");

        // Membership change on an uninitialized node fails remotely.
        let change = || openraft::ChangeMembers::AddVoterIds(BTreeSet::from([100]));
        assert!(
            send_change_membership(&ctl.addr, SECRET, 1, change(), "bad".into(), None)
                .await
                .is_err()
        );
        assert!(
            send_change_membership(&ctl.addr, SECRET, 9, change(), GOOD_PROOF.into(), None)
                .await
                .is_err()
        );
        let err = send_change_membership(&ctl.addr, SECRET, 1, change(), GOOD_PROOF.into(), None)
            .await
            .unwrap_err();
        assert!(!err.is_empty());
        // Proof valid but body is not a ChangeMembers value.
        let err = authed_roundtrip_inner(
            &ctl.addr,
            SECRET,
            1,
            None,
            ControlMessage::ChangeMembership {
                req: serde_json::json!({"bogus": 1}),
                proof: GOOD_PROOF.into(),
            },
        )
        .await;
        assert!(err.is_err());
        node.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn client_write_connect_failure_is_undispatched() {
        let err = send_client_write_outcome(
            &dead_addr(),
            SECRET,
            1,
            set_token("t"),
            GOOD_PROOF.into(),
            None,
            tokio::time::Instant::now() + crate::cluster::manager::RAFT_WRITE_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ClientWriteSendError::Undispatched(_)),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn client_write_expired_deadline_is_undispatched() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let err = send_client_write_outcome(
            &addr,
            SECRET,
            1,
            set_token("t"),
            GOOD_PROOF.into(),
            None,
            tokio::time::Instant::now(),
        )
        .await
        .unwrap_err();
        let undispatched = matches!(&err, ClientWriteSendError::Undispatched(_));
        assert!(undispatched, "dispatched");
        assert!(format!("{err:?}").contains("timed out"));
    }
    #[tokio::test]
    #[serial_test::serial]
    async fn follower_forwards_client_write_to_leader() {
        // Leader (id 1) and a learner (id 2), each serving the control plane.
        let leader = raft_node(1).await;
        let leader_ctl = serve_ctl(leader.raft.clone(), None, None).await;
        let follower = raft_node(2).await;
        let fwd = ClientWriteForwardCtx {
            secret: SECRET.into(),
            local_id: 2,
            meta: Arc::new(ClusterMeta::new()),
            tls_client: None,
        };
        let follower_ctl = serve_ctl(follower.raft.clone(), Some(fwd), None).await;

        leader
            .raft
            .initialize(BTreeMap::from([(
                1,
                BasicNode {
                    addr: leader_ctl.addr.clone(),
                },
            )]))
            .await
            .unwrap();
        wait_for_leader(&leader.raft, 1).await;

        // A write sent straight to the leader commits.
        let resp = send_client_write(
            &leader_ctl.addr,
            SECRET,
            3,
            set_token("t1"),
            GOOD_PROOF.into(),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(resp, ClusterResponse::Ok), "{resp:?}");

        // Replicate to the learner over the control plane (append_entries).
        leader
            .raft
            .add_learner(
                2,
                BasicNode {
                    addr: follower_ctl.addr.clone(),
                },
                true,
            )
            .await
            .unwrap();
        wait_for_leader(&follower.raft, 1).await;

        // The learner forwards to the leader it learned from replication.
        let resp = send_client_write(
            &follower_ctl.addr,
            SECRET,
            3,
            set_token("t2"),
            GOOD_PROOF.into(),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(resp, ClusterResponse::Ok), "{resp:?}");

        // Membership change through the control plane on the leader.
        send_change_membership(
            &leader_ctl.addr,
            SECRET,
            3,
            openraft::ChangeMembers::AddVoterIds(BTreeSet::from([2])),
            GOOD_PROOF.into(),
            None,
        )
        .await
        .unwrap();

        leader.raft.shutdown().await.unwrap();
        follower.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn serve_control_plane_binds_and_reports_conflicts() {
        let node = raft_node(100).await;
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let noop_join: JoinAcceptFn = Arc::new(|_, _, _, _| Err("x".into()));
        let res = serve_control_plane(
            taken.local_addr().unwrap(),
            SECRET.into(),
            100,
            node.raft.clone(),
            noop_join,
            Arc::new(|_| {}),
            Arc::new(|_| ControlMessage::AdminOk),
            Arc::new(|_| serde_json::Value::Null),
            Arc::new(|_| true),
            Arc::new(|_, _| true),
            None,
            None,
        )
        .await;
        assert!(res.is_err(), "bind conflict must be reported");

        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let bind: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        tokio::spawn(serve_control_plane(
            bind,
            SECRET.into(),
            100,
            node.raft.clone(),
            Arc::new(|_, _, _, _| Err("x".into())),
            Arc::new(|_| {}),
            Arc::new(|_| ControlMessage::AdminOk),
            Arc::new(|_| serde_json::Value::Null),
            Arc::new(|_| true),
            Arc::new(|_, _| true),
            None,
            None,
        ));
        let addr = bind.to_string();
        let ok = tokio::time::timeout(WAIT, async {
            loop {
                if send_admin(
                    &addr,
                    SECRET,
                    1,
                    ControlMessage::RevokeViewer {
                        viewer_id: "v".into(),
                    },
                    None,
                )
                .await
                .is_ok()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(ok.is_ok());
        node.raft.shutdown().await.unwrap();
    }

    #[test]
    fn control_preauth_slots_are_bounded_per_ip() {
        let budget = PreauthBudget::new();
        let ip = test_ip(70);
        let mut held = Vec::new();
        for _ in 0..MAX_PREAUTH_CONN_PER_IP {
            held.push(budget.try_acquire(ip, false).expect("per-ip slot"));
        }
        assert!(budget.try_acquire(ip, false).is_none());
        drop(held);
        assert!(budget.try_acquire(ip, false).is_some());
        // The per-source bucket is released with the last held slot.
        assert!(budget.per_ip.lock().get(&ip).is_none_or(|n| *n == 0));
    }
}
