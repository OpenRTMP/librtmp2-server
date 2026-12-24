//! HTTP server (axum) — REST API + stats endpoints.
//!
//! Endpoints:
//!   GET    /api/v1/health                       public `status`; details with Bearer
//!   GET    /api/v1/streams                      Bearer token (includes keys)
//!   POST   /api/v1/streams                      Bearer token, returns keys
//!   DELETE /api/v1/streams/:id                   Bearer token
//!
//!   GET    /stats?key=<stats_key>               flat JSON stats (no stream ids)
//!   GET    /api/v1/streams/:id/stats            Bearer = full JSON; key = flat public JSON
//!   GET    /stats-nginx?key=<stats_key>         XML (nginx-rtmp compatible)
//!
//! The key-protected public stats routes answer cross-origin requests
//! (`Access-Control-Allow-Origin: *`, see [`public_stats_cors`]) so browser
//! overlays can poll them directly. Bearer-protected admin routes get no CORS
//! headers.

use axum::extract::{ConnectInfo, DefaultBodyLimit, FromRequestParts, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header, request::Parts};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::config::ServerConfig;
use crate::db::{Db, DbLookup, Player, Publisher, Stream, StreamViewer};
use crate::keygen::keygen_stream_key;
use crate::rate_limit::{self, RateLimiter};
use crate::rtmp_bridge::DbRtmpBridge;
use crate::state::{CoordError, StateCoordinator};

pub struct AppState {
    pub db: Arc<Db>,
    pub config: ServerConfig,
    /// Live bearer token (may be refreshed when a joiner installs the cluster token).
    pub api_token: Arc<parking_lot::RwLock<String>>,
    pub rtmp_bridge: Arc<DbRtmpBridge>,
    /// Durable mutations (standalone DB or Raft).
    pub coordinator: Arc<StateCoordinator>,
    /// Stream IDs deleted via this API while RTMP connections are active.
    /// The RTMP poll loop reads this set and evicts matching connections.
    pub deleted_streams: Arc<Mutex<HashSet<String>>>,
    /// HTTP-owned subset of [`Self::deleted_streams`] that must not be
    /// auto-pruned when no local sessions remain (Raft begin_delete ambiguity,
    /// remote-only drain). Transient cluster force-unpublish markers stay only
    /// in `deleted_streams` and are pruned after local sessions drain.
    pub sticky_deleted_streams: Arc<Mutex<HashSet<String>>>,
    /// Viewer slot IDs revoked via HTTP while RTMP player sessions are active.
    pub revoked_viewers: Arc<Mutex<HashMap<String, Instant>>>,
}

/// Build the Axum router, wiring all HTTP handlers to the shared application state.
pub fn router(state: Arc<AppState>) -> Router {
    let limiter = RateLimiter::new(
        state.config.http_rate_limit_config(),
        state.config.http_trusted_proxies.clone(),
        Arc::clone(&state.api_token),
    );
    Router::new()
        .route("/api/v1/health", get(handle_health))
        .route("/stats", get(handle_stats_json))
        .route("/stats-nginx", get(handle_stats_nginx))
        .route("/stat.xsl", get(handle_stat_xsl))
        .route(
            "/api/v1/streams",
            get(handle_streams_list).post(handle_stream_create),
        )
        .route("/api/v1/streams/{id}", delete(handle_stream_delete))
        .route("/api/v1/streams/{id}/stats", get(handle_stream_stats))
        .route(
            "/api/v1/streams/{id}/players",
            get(handle_stream_players_list).post(handle_stream_player_create),
        )
        .route(
            "/api/v1/streams/{id}/players/{player_id}",
            delete(handle_stream_player_delete),
        )
        .route("/api/v1/cluster", get(handle_cluster_get))
        .route("/api/v1/cluster/nodes", get(handle_cluster_nodes))
        .route("/api/v1/cluster/streams", get(handle_cluster_streams))
        .route(
            "/api/v1/cluster/nodes/{id}/drain",
            post(handle_cluster_drain_node),
        )
        .route(
            "/api/v1/cluster/nodes/{id}/resume",
            post(handle_cluster_resume_node),
        )
        .route(
            "/api/v1/cluster/nodes/{id}/promote",
            post(handle_cluster_promote_node),
        )
        .route(
            "/api/v1/cluster/nodes/{id}",
            delete(handle_cluster_remove_node),
        )
        .route(
            "/api/v1/cluster/join-proof",
            post(handle_cluster_join_proof),
        )
        // Innermost layer: runs before handler extractors, so an anonymous
        // caller never gets a request body buffered or parsed.
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_bearer_for_mutations,
        ))
        .layer(DefaultBodyLimit::max(state.config.http_max_body_bytes))
        .layer(middleware::from_fn_with_state(
            limiter,
            rate_limit::middleware,
        ))
        // Outermost, so rate-limit and routing errors on public stats routes
        // stay readable cross-origin too.
        .layer(middleware::from_fn(public_stats_cors))
        .with_state(state)
}

/// Every state-changing request needs the admin Bearer token. The handlers
/// check it too; this gate answers 401 before their `Json`/`Path` extractors
/// run, so unauthenticated callers cannot probe body validation or make the
/// server parse request bodies. The API has no cookie or other ambient
/// credential, so a browser cannot attach this header cross-origin without a
/// CORS preflight, which admin routes never grant (see `public_stats_cors`).
async fn require_bearer_for_mutations(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    if !matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    ) && !bearer_ok(&state, request.headers())
    {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    next.run(request).await
}

// ---------- CORS (public stats only) ----------

/// Key-protected stats routes that browser overlays may read cross-origin:
/// `/stats`, `/stats-nginx`, `/stat.xsl` and the `?key=` form of
/// `/api/v1/streams/:id/stats`. The per-stream route only counts when the
/// request carries no `Authorization` header, so its Bearer (admin) answer is
/// never shared with other origins.
fn is_public_stats_request(path: &str, headers: &HeaderMap) -> bool {
    match path {
        "/stats" | "/stats-nginx" | "/stat.xsl" => true,
        _ => {
            !headers.contains_key(header::AUTHORIZATION)
                && path
                    .strip_prefix("/api/v1/streams/")
                    .and_then(|rest| rest.strip_suffix("/stats"))
                    .is_some_and(|id| !id.is_empty() && !id.contains('/'))
        }
    }
}

/// Adds `Access-Control-Allow-Origin: *` to every response of the public stats
/// routes (live, offline, invalid key, missing key, rate limited) and answers
/// their CORS preflight. Only `GET` is allowed and no request headers, so a
/// cross-origin page cannot attach a Bearer token through a preflight. The
/// `stats_key` still has to be known: CORS only lets a page that already has
/// it read the answer.
async fn public_stats_cors(request: Request, next: Next) -> Response {
    if !is_public_stats_request(request.uri().path(), request.headers()) {
        return next.run(request).await;
    }
    if request.method() == Method::OPTIONS {
        let mut response = StatusCode::NO_CONTENT.into_response();
        let h = response.headers_mut();
        h.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, OPTIONS"),
        );
        h.insert(
            header::ACCESS_CONTROL_MAX_AGE,
            HeaderValue::from_static("86400"),
        );
        return response;
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    response
}

fn now_ts() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn http_peer(state: &AppState, addr: ClientAddr, headers: &HeaderMap) -> String {
    // Without a real peer address (e.g. `ConnectInfo` missing from a
    // non-standard embedding), there is no basis for deciding whether the
    // peer is a trusted proxy, so X-Forwarded-For must not be honored.
    let Some(peer) = addr.0 else {
        return "unknown".to_string();
    };
    rate_limit::resolve_client_ip(
        peer,
        headers.get("X-Forwarded-For"),
        &state.config.http_trusted_proxies,
    )
    .to_string()
}

/// Optional peer address for access logs. Missing in unit tests that use
/// `oneshot` without `ConnectInfo`; production always has it via
/// `into_make_service_with_connect_info`.
struct ClientAddr(Option<std::net::IpAddr>);

impl<S> FromRequestParts<S> for ClientAddr
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(ClientAddr(
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ConnectInfo(addr)| addr.ip()),
        ))
    }
}

fn log_http_access(method: &str, path: &str, peer: &str, status: StatusCode, detail: &str) {
    let code = status.as_u16();
    if detail.is_empty() {
        crate::log_info!("HTTP: {method} {path} from {peer} → {code}");
    } else {
        crate::log_info!("HTTP: {method} {path} from {peer} → {code} {detail}");
    }
}

// ---------- errors ----------

fn err_json(status: StatusCode, code: &str, msg: &str) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": msg}})),
    )
        .into_response()
}

fn err_xml(status: StatusCode, msg: &str) -> Response {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<rtmp><error>{}</error></rtmp>\n",
        xml_escape(msg)
    );
    xml_response(status, body)
}

fn xml_response(status: StatusCode, body: String) -> Response {
    (
        status,
        [("Content-Type", "application/xml; charset=utf-8")],
        body,
    )
        .into_response()
}

fn public_stats_text(status: StatusCode, msg: &str) -> Response {
    (
        status,
        [("Content-Type", "text/plain; charset=utf-8")],
        msg.to_string(),
    )
        .into_response()
}

const PUBLIC_STATS_OFFLINE_MSG: &str = "Stream offline";

/// Uniform offline response for public stats routes. Returned for both valid
/// keys with no active publisher and failed stats-key auth so remote clients
/// cannot distinguish guesses from offline streams.
fn public_stats_offline_response() -> Response {
    public_stats_text(StatusCode::OK, PUBLIC_STATS_OFFLINE_MSG)
}

/// The document a valid key gets while its stream has no session.
fn public_stats_offline_nginx() -> Response {
    xml_response(StatusCode::OK, build_nginx_xml(&[], &[], true))
}

/// XML 1.0 forbids most control characters; the rest of the five reserved
/// characters are escaped so attacker-controlled strings (RTMP `app`,
/// stream names) can't inject markup into the stats document.
fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\t' | '\n' | '\r' => out.push(c),
            // XML 1.0 also forbids the non-characters U+FFFE/U+FFFF and the
            // surrogate range (not representable in Rust char).
            '\u{FFFE}' | '\u{FFFF}' => {}
            c if (c as u32) < 0x20 => {}
            c => out.push(c),
        }
    }
    out
}

// ---------- auth ----------

/// Real request authorization for Bearer-protected handlers. Delegates to
/// `rate_limit::bearer_authenticated`, which the rate-limit middleware also
/// uses (to preview auth status for bucket selection) — sharing one
/// implementation keeps the two checks from drifting apart.
fn bearer_ok(state: &AppState, headers: &HeaderMap) -> bool {
    rate_limit::bearer_authenticated(headers, &state.api_token.read())
}

fn stats_key_lookup(
    state: &AppState,
    key: &str,
    stream_id: Option<&str>,
) -> Option<crate::db::Stream> {
    if key.is_empty() {
        return None;
    }
    match state.db.stream_find_by_stats_key(key) {
        DbLookup::Ok(s) if stream_id.is_none_or(|id| s.id == id) => Some(s),
        DbLookup::Ok(_) | DbLookup::Missing | DbLookup::Failed => None,
    }
}

const STATS_MIN_RESPONSE: Duration = Duration::from_millis(50);

/// Holds an offline or error answer back until [`STATS_MIN_RESPONSE`], so its
/// timing does not tell an unknown key from a valid one whose stream is
/// offline. Live answers are sent at once: their content already shows that
/// the key is valid.
async fn pace_public_stats(start: Instant, response: Response) -> Response {
    if let Some(remaining) = STATS_MIN_RESPONSE.checked_sub(start.elapsed()) {
        tokio::time::sleep(remaining).await;
    }
    response
}

#[derive(Deserialize, Default)]
pub struct KeyQuery {
    #[serde(default)]
    key: String,
}

fn is_valid_stream_key_part(value: &str) -> bool {
    if value.is_empty() || value.len() > 63 {
        return false;
    }
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Publish/play/stats keys: safe ASCII, no slashes, minimum entropy via length.
fn is_valid_access_key(value: &str) -> bool {
    crate::keygen::is_valid_access_key(value)
}

fn trim_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

enum AccessKeyFieldError {
    Invalid,
    GenerationFailed,
}

fn resolve_or_generate_access_key(
    provided: Option<String>,
    prefix: &str,
) -> Result<String, AccessKeyFieldError> {
    match trim_optional_string(provided) {
        Some(key) => {
            if !is_valid_access_key(&key) {
                return Err(AccessKeyFieldError::Invalid);
            }
            Ok(key)
        }
        None => keygen_stream_key(prefix).map_err(|_| AccessKeyFieldError::GenerationFailed),
    }
}

const ACCESS_KEY_VALIDATION_MSG: &str = crate::keygen::ACCESS_KEY_VALIDATION_MSG;

fn access_keys_must_be_unique(keys: &[&str]) -> bool {
    let mut seen = HashSet::with_capacity(keys.len());
    keys.iter().all(|k| seen.insert(*k))
}

fn is_valid_display_name(value: &str) -> bool {
    !value.is_empty() && value.chars().count() <= 128 && !value.chars().any(char::is_control)
}

fn viewer_to_json(v: &StreamViewer) -> Value {
    json!({
        "id": v.id,
        "name": v.name,
        "play_key": v.play_key,
        "enabled": v.enabled,
        "created_at": v.created_at,
    })
}

fn stream_to_json_with_players(s: &Stream, players: Vec<Value>) -> Value {
    json!({
        "id": s.id,
        "name": s.name,
        "app": s.app,
        "publish_key": s.publish_key,
        "play_key": s.play_key,
        "stats_key": s.stats_key,
        "players": players,
        "enabled": s.enabled,
        "created_at": s.created_at,
    })
}

fn stream_to_json(db: &Db, s: &Stream) -> Result<Value, String> {
    let viewers = db
        .viewer_list_checked(&s.id)
        .map_err(|e| format!("viewer_list({}): {e}", s.id))?;
    let players: Vec<Value> = viewers.iter().map(viewer_to_json).collect();
    Ok(stream_to_json_with_players(s, players))
}

fn create_viewer_row(
    stream_id: &str,
    name: &str,
    play_key: &str,
    created_at: i64,
) -> Option<StreamViewer> {
    let viewer_id = keygen_stream_key(crate::keygen::PREFIX_VIEWER_ID).ok()?;
    Some(StreamViewer {
        id: viewer_id,
        stream_id: stream_id.to_string(),
        name: name.to_string(),
        play_key: play_key.to_string(),
        enabled: true,
        created_at,
    })
}

// ---------- JSON stats builder ----------

// Serialized directly instead of through `serde_json::Value`, which would
// allocate a map per session. Fields are in alphabetical order, the order in
// which `Value` writes them.

#[derive(Serialize)]
struct VideoStats<'a> {
    codec: &'a str,
    fps: f64,
    height: u32,
    width: u32,
}

#[derive(Serialize)]
struct AudioStats<'a> {
    codec: &'a str,
}

/// Key-protected public stats: flat JSON without stream identifiers.
#[derive(Serialize)]
struct PublicStats<'a> {
    audio: AudioStats<'a>,
    bitrate_kbps: f64,
    bytes_in: u64,
    rtt_ms: f64,
    uptime: i64,
    video: VideoStats<'a>,
}

#[derive(Serialize)]
struct PublisherStats<'a> {
    app: &'a str,
    audio: AudioStats<'a>,
    bitrate_kbps: f64,
    bytes_in: u64,
    id: &'a str,
    name: &'a str,
    rtt_ms: f64,
    uptime: i64,
    video: VideoStats<'a>,
}

#[derive(Serialize)]
struct PlayerStats<'a> {
    app: &'a str,
    bitrate_kbps: f64,
    bytes_out: u64,
    id: &'a str,
    rtt_ms: f64,
    stream_name: &'a str,
    uptime: i64,
}

#[derive(Serialize)]
struct StatsSummary {
    players: usize,
    publishers: usize,
    total_clients: usize,
}

#[derive(Serialize)]
struct FullStats<'a> {
    players: Vec<PlayerStats<'a>>,
    streams: Vec<PublisherStats<'a>>,
    summary: StatsSummary,
}

fn video_stats(p: &Publisher) -> VideoStats<'_> {
    VideoStats {
        codec: &p.video_codec,
        fps: p.fps,
        height: p.video_height,
        width: p.video_width,
    }
}

fn full_stats<'a>(pubs: &'a [Publisher], players: &'a [Player]) -> FullStats<'a> {
    let now = now_ts();
    FullStats {
        players: players
            .iter()
            .map(|pl| PlayerStats {
                app: &pl.app,
                bitrate_kbps: pl.bitrate_kbps,
                bytes_out: pl.bytes_out,
                id: &pl.id,
                rtt_ms: pl.rtt_ms,
                stream_name: &pl.stream_name,
                uptime: (now - pl.connected_at).max(0),
            })
            .collect(),
        streams: pubs
            .iter()
            .map(|p| PublisherStats {
                app: &p.app,
                audio: AudioStats {
                    codec: &p.audio_codec,
                },
                bitrate_kbps: p.bitrate_kbps,
                bytes_in: p.bytes_in,
                id: &p.stream_id,
                name: &p.stream_name,
                rtt_ms: p.rtt_ms,
                uptime: (now - p.connected_at).max(0),
                video: video_stats(p),
            })
            .collect(),
        summary: StatsSummary {
            players: players.len(),
            publishers: pubs.len(),
            total_clients: pubs.len() + players.len(),
        },
    }
}

/// Full statistics of one stream, for Bearer-authenticated callers.
fn stream_stats_response(db: &Db, stream_id: &str) -> Response {
    let (pubs, players) = db.stats_sessions(Some(stream_id));
    Json(full_stats(&pubs, &players)).into_response()
}

fn public_stats(p: &Publisher) -> PublicStats<'_> {
    PublicStats {
        audio: AudioStats {
            codec: &p.audio_codec,
        },
        bitrate_kbps: p.bitrate_kbps,
        bytes_in: p.bytes_in,
        rtt_ms: p.rtt_ms,
        uptime: (now_ts() - p.connected_at).max(0),
        video: video_stats(p),
    }
}

/// The public JSON answer while the stream is live; `None` when offline.
fn public_stats_response(db: &Db, stream_id: &str) -> Option<Response> {
    let pubs = db.stats_publishers(stream_id);
    pubs.first().map(|p| Json(public_stats(p)).into_response())
}

// ---------- XML stats (nginx-rtmp compatible) ----------

fn build_nginx_xml(pubs: &[Publisher], players: &[Player], redact_identifiers: bool) -> String {
    use std::fmt::Write;

    let now = now_ts();
    let app_name = if redact_identifiers {
        "live"
    } else {
        pubs.first()
            .map(|p| p.app.as_str())
            .or_else(|| players.first().map(|pl| pl.app.as_str()))
            .unwrap_or("live")
    };
    let mut out = String::with_capacity(8192);
    let _ = write!(
        out,
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
         <?xml-stylesheet type=\"text/xsl\" href=\"/stat.xsl\"?>\n<rtmp>\n  <server>\n\
         \x20\x20\x20\x20<application>\n      <name>{}</name>\n      <live>\n",
        xml_escape(app_name),
    );

    // nginx-rtmp represents a stream as one <stream> element per stream name,
    // with one <client> child per connected session (publisher and players
    // alike). Emitting a separate <stream> per publisher/player — as this
    // used to — makes a viewer session shadow the publisher's bitrate under
    // the same (possibly redacted) name, since consumers like NOALBS match
    // on stream name and take the last hit.
    struct StreamGroup {
        label: String,
        uptime_ms: i64,
        bw_in: i64,
        bytes_in: u64,
        bw_out: i64,
        bytes_out: u64,
        publishing: bool,
        video: Option<(u32, u32, f64, String)>,
        audio: Option<(String, u32, u32)>,
        clients: String,
    }

    fn find_group<'g>(groups: &'g mut Vec<StreamGroup>, label: &str) -> &'g mut StreamGroup {
        if let Some(idx) = groups.iter().position(|g| g.label == label) {
            return &mut groups[idx];
        }
        groups.push(StreamGroup {
            label: label.to_string(),
            uptime_ms: 0,
            bw_in: 0,
            bytes_in: 0,
            bw_out: 0,
            bytes_out: 0,
            publishing: false,
            video: None,
            audio: None,
            clients: String::new(),
        });
        let last = groups.len() - 1;
        &mut groups[last]
    }

    let mut groups: Vec<StreamGroup> = Vec::new();

    for p in pubs {
        let uptime_ms = (now - p.connected_at).max(0) * 1000;
        // librtmp2-server tracks one combined bitrate per publisher, not separate
        // audio/video bandwidth like nginx-rtmp does, so bw_video mirrors bw_in —
        // nginx-rtmp-compatible consumers (e.g. NOALBS) read bw_video for switching.
        let bw_in = (p.bitrate_kbps * 1000.0) as i64;
        let stream_label = if redact_identifiers {
            "stream"
        } else {
            p.stream_name.as_str()
        };

        let group = find_group(&mut groups, stream_label);
        group.uptime_ms = uptime_ms;
        group.bw_in = bw_in;
        group.bytes_in = p.bytes_in;
        group.publishing = true;
        if !p.video_codec.is_empty() {
            group.video = Some((p.video_width, p.video_height, p.fps, p.video_codec.clone()));
        }
        if !p.audio_codec.is_empty() {
            group.audio = Some((p.audio_codec.clone(), p.audio_sample_rate, p.audio_channels));
        }
        let _ = write!(
            group.clients,
            "          <client>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<time>{uptime_ms}</time>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<flashver>FMLE/3.0</flashver>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<dropped>0</dropped>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<avsync>0</avsync>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<timestamp>{uptime_ms}</timestamp>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<active>1</active>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<publisher>1</publisher>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20</client>\n",
        );
    }

    for pl in players {
        let uptime_ms = (now - pl.connected_at).max(0) * 1000;
        let bw_out = (pl.bitrate_kbps * 1000.0) as i64;
        let stream_label = if redact_identifiers {
            "stream"
        } else {
            pl.stream_name.as_str()
        };

        let group = find_group(&mut groups, stream_label);
        if group.clients.is_empty() {
            group.uptime_ms = uptime_ms;
        }
        group.bw_out += bw_out;
        group.bytes_out += pl.bytes_out;
        let _ = write!(
            group.clients,
            "          <client>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<time>{uptime_ms}</time>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<flashver>FMLE/3.0</flashver>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<dropped>0</dropped>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<avsync>0</avsync>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<timestamp>{uptime_ms}</timestamp>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<active>1</active>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<publisher>0</publisher>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20</client>\n",
        );
    }

    for g in &groups {
        let _ = write!(
            out,
            "        <stream>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<name>{}</name>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<time>{}</time>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<bw_in>{}</bw_in>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<bytes_in>{}</bytes_in>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<bw_out>{}</bw_out>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<bytes_out>{}</bytes_out>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<bw_audio>0</bw_audio>\n\
             \x20\x20\x20\x20\x20\x20\x20\x20<bw_video>{}</bw_video>\n",
            xml_escape(&g.label),
            g.uptime_ms,
            g.bw_in,
            g.bytes_in,
            g.bw_out,
            g.bytes_out,
            g.bw_in,
        );

        if g.publishing {
            out.push_str("        <publishing/>\n        <active/>\n");
        }

        if g.video.is_some() || g.audio.is_some() {
            // NOALBS's Nginx provider models <meta> as requiring both <video>
            // and <audio> children (neither is optional in its Rust struct),
            // so a <meta> with only one of them fails to deserialize and the
            // whole stream reads as unparseable — i.e. offline. Always emit
            // both; an empty self-closing element is valid since every field
            // inside Video/Audio on the NOALBS side is itself optional.
            out.push_str("          <meta>\n");

            if let Some((width, height, fps, codec)) = &g.video {
                let _ = write!(
                    out,
                    "            <video>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<width>{width}</width>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<height>{height}</height>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<frame_rate>{fps:.1}</frame_rate>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<codec>{}</codec>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<profile>baseline</profile>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<level>3.1</level>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20</video>\n",
                    xml_escape(codec),
                );
            } else {
                out.push_str("            <video/>\n");
            }

            if let Some((codec, sample_rate, channels)) = &g.audio {
                let _ = write!(
                    out,
                    "            <audio>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<codec>{}</codec>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<sample_rate>{sample_rate}</sample_rate>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20<channels>{channels}</channels>\n\
                     \x20\x20\x20\x20\x20\x20\x20\x20\x20\x20</audio>\n",
                    xml_escape(codec),
                );
            } else {
                out.push_str("            <audio/>\n");
            }

            out.push_str("          </meta>\n");
        }

        out.push_str(&g.clients);
        out.push_str("        </stream>\n");
    }

    let _ = write!(
        out,
        "        <nclients>{}</nclients>\n      </live>\n    </application>\n  </server>\n</rtmp>\n",
        pubs.len() + players.len()
    );

    out
}

// ---------- handlers ----------

async fn handle_health(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if bearer_ok(&state, &headers) {
        #[cfg(feature = "cluster")]
        {
            if let Some(mgr) = state.coordinator.cluster_manager() {
                return Json(json!({
                    "status": "ok",
                    "timestamp": now_ts(),
                    "rtmp_port": state.config.rtmp_port(),
                    "rtmps_enabled": state.config.tls_enabled,
                    "rtmps_port": state.config.rtmps_port(),
                    "cluster": mgr.health_cluster_block(),
                }))
                .into_response();
            }
        }
        return Json(json!({
            "status": "ok",
            "timestamp": now_ts(),
            "rtmp_port": state.config.rtmp_port(),
            "rtmps_enabled": state.config.tls_enabled,
            "rtmps_port": state.config.rtmps_port(),
            "cluster": { "enabled": false },
        }))
        .into_response();
    }
    Json(json!({"status": "ok"})).into_response()
}

async fn handle_stats_json(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    Query(q): Query<KeyQuery>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    let start = Instant::now();
    if q.key.is_empty() {
        let status = StatusCode::UNAUTHORIZED;
        log_http_access("GET", "/stats", &peer, status, "stats_key required");
        return pace_public_stats(start, public_stats_text(status, "stats_key required")).await;
    }
    let Some(s) = stats_key_lookup(&state, &q.key, None) else {
        log_http_access("GET", "/stats", &peer, StatusCode::OK, "invalid stats key");
        return pace_public_stats(start, public_stats_offline_response()).await;
    };
    let live = public_stats_response(&state.db, &s.id);
    let offline = if live.is_some() { "" } else { " offline" };
    log_http_access(
        "GET",
        "/stats",
        &peer,
        StatusCode::OK,
        &format!("stream='{}'{offline}", s.id),
    );
    match live {
        Some(response) => response,
        None => pace_public_stats(start, public_stats_offline_response()).await,
    }
}

/// Dark-themed nginx-rtmp-compatible XSLT stylesheet for `/stats-nginx`. The
/// XML response links here via an `<?xml-stylesheet?>` processing
/// instruction, so browsers render the raw XML as an HTML table instead —
/// same idea as `nginx-rtmp-module`'s classic `stat.xsl`, just dark.
const STAT_XSL: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<xsl:stylesheet version="1.0" xmlns:xsl="http://www.w3.org/1999/XSL/Transform">
<xsl:output method="html" encoding="utf-8" indent="yes" doctype-system="about:legacy-compat"/>
<xsl:template match="/rtmp">
<html>
<head>
<title>librtmp2-server stats</title>
<meta charset="utf-8"/>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body {
    background: #0d1117; color: #c9d1d9; margin: 1rem;
    font-family: Roboto, -apple-system, "Segoe UI", sans-serif;
  }
  table { border-collapse: collapse; width: 100%; background: #161b22; border: 1px solid #21262d; }
  th, td { padding: 0.35rem 0.6rem; border-bottom: 1px solid #21262d; border-right: 1px solid #21262d; text-align: left; font-size: 0.85rem; }
  th:last-child, td:last-child { border-right: none; }
  tr:last-child td { border-bottom: none; }
  th { background: #0d1117; color: #8b949e; font-size: 0.7rem; text-transform: uppercase; letter-spacing: 0.05em; }
  tbody tr:hover { background: #1c2128; }
  .state-live { color: #3fb950; font-weight: 600; }
  .state-off { color: #f85149; font-weight: 600; }
  .section { background: #21262d; font-weight: 600; }
  .clients { margin: 0; padding: 0.5rem 0.6rem 0.6rem; background: #0d1117; }
  .clients table { background: transparent; border: none; }
  .clients th, .clients td { font-size: 0.78rem; padding: 0.3rem 0.6rem; border-right: none; border-bottom: 1px solid #1c2128; }
  details summary { cursor: pointer; color: #58a6ff; font-size: 0.8rem; list-style: none; }
  details summary::-webkit-details-marker { display: none; }
  details summary::before { content: "▸ "; }
  details[open] summary::before { content: "▾ "; }
  .empty { color: #484f58; font-style: italic; padding: 0.6rem; }
</style>
</head>
<body>
<xsl:for-each select="server/application">
  <table>
    <thead>
      <tr>
        <th rowspan="2">RTMP</th>
        <th rowspan="2">#clients</th>
        <th colspan="4">Video</th>
        <th colspan="4">Audio</th>
        <th rowspan="2">In bytes</th>
        <th rowspan="2">Out bytes</th>
        <th rowspan="2">In bits/s</th>
        <th rowspan="2">Out bits/s</th>
        <th rowspan="2">State</th>
        <th rowspan="2">Time</th>
      </tr>
      <tr>
        <th>codec</th><th>bits/s</th><th>size</th><th>fps</th>
        <th>codec</th><th>bits/s</th><th>freq</th><th>chan</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td colspan="15">Accepted: <xsl:value-of select="live/nclients"/></td>
      </tr>
      <tr class="section">
        <td colspan="15"><xsl:value-of select="name"/></td>
      </tr>
      <xsl:choose>
        <xsl:when test="live/stream">
          <xsl:for-each select="live/stream">
          <tr>
            <td><xsl:value-of select="name"/></td>
            <td><xsl:value-of select="count(client)"/></td>
            <td><xsl:value-of select="meta/video/codec"/></td>
            <td><xsl:value-of select="round(bw_video div 1000)"/>K</td>
            <td><xsl:value-of select="meta/video/width"/>x<xsl:value-of select="meta/video/height"/></td>
            <td><xsl:value-of select="meta/video/frame_rate"/></td>
            <td><xsl:value-of select="meta/audio/codec"/></td>
            <td><xsl:value-of select="round(bw_audio div 1000)"/>K</td>
            <td><xsl:value-of select="meta/audio/sample_rate"/></td>
            <td><xsl:value-of select="meta/audio/channels"/></td>
            <td><xsl:value-of select="bytes_in"/></td>
            <td><xsl:value-of select="bytes_out"/></td>
            <td><xsl:value-of select="round(bw_in div 1000)"/>Kb/s</td>
            <td><xsl:value-of select="round(bw_out div 1000)"/>Kb/s</td>
            <td>
              <xsl:choose>
                <xsl:when test="active"><span class="state-live">LIVE</span></xsl:when>
                <xsl:otherwise><span class="state-off">OFFLINE</span></xsl:otherwise>
              </xsl:choose>
            </td>
            <td><xsl:value-of select="round(time div 1000)"/>s</td>
          </tr>
          <tr>
            <td colspan="16" style="padding: 0;">
              <details>
                <summary style="padding: 0.3rem 0.6rem;">
                  <xsl:value-of select="count(client)"/> client(s)
                </summary>
                <div class="clients">
                  <table>
                    <thead>
                      <tr><th>Role</th><th>Time</th><th>Dropped</th></tr>
                    </thead>
                    <tbody>
                      <xsl:for-each select="client">
                      <tr>
                        <td>
                          <xsl:choose>
                            <xsl:when test="publisher = 1">publisher</xsl:when>
                            <xsl:otherwise>player</xsl:otherwise>
                          </xsl:choose>
                        </td>
                        <td><xsl:value-of select="round(time div 1000)"/>s</td>
                        <td><xsl:value-of select="dropped"/></td>
                      </tr>
                      </xsl:for-each>
                    </tbody>
                  </table>
                </div>
              </details>
            </td>
          </tr>
          </xsl:for-each>
        </xsl:when>
        <xsl:otherwise>
          <tr><td colspan="16" class="empty">live streams: 0</td></tr>
        </xsl:otherwise>
      </xsl:choose>
    </tbody>
  </table>
</xsl:for-each>
</body>
</html>
</xsl:template>
</xsl:stylesheet>
"#;

async fn handle_stat_xsl(
    addr: ClientAddr,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    log_http_access("GET", "/stat.xsl", &peer, StatusCode::OK, "");
    (
        StatusCode::OK,
        [("Content-Type", "text/xsl; charset=utf-8")],
        STAT_XSL,
    )
        .into_response()
}

async fn handle_stats_nginx(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    Query(q): Query<KeyQuery>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    let start = Instant::now();
    if q.key.is_empty() {
        let status = StatusCode::UNAUTHORIZED;
        log_http_access("GET", "/stats-nginx", &peer, status, "stats_key required");
        return pace_public_stats(start, err_xml(status, "Missing stats key")).await;
    }
    let Some(s) = stats_key_lookup(&state, &q.key, None) else {
        log_http_access(
            "GET",
            "/stats-nginx",
            &peer,
            StatusCode::OK,
            "invalid stats key",
        );
        return pace_public_stats(start, public_stats_offline_nginx()).await;
    };
    log_http_access(
        "GET",
        "/stats-nginx",
        &peer,
        StatusCode::OK,
        &format!("stream='{}'", s.id),
    );
    let (pubs, players) = state.db.stats_sessions(Some(&s.id));
    if pubs.is_empty() && players.is_empty() {
        return pace_public_stats(start, public_stats_offline_nginx()).await;
    }
    xml_response(StatusCode::OK, build_nginx_xml(&pubs, &players, true))
}

async fn handle_streams_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    // Bearer-authenticated admin view — includes keys for panels like librtmp2-server-panel.
    let streams = match state.db.stream_list_checked() {
        Ok(streams) => streams,
        Err(e) => {
            crate::log_error!("GET /api/v1/streams: {e}");
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "DB_ERROR",
                "stream list unavailable",
            );
        }
    };
    let mut list = Vec::with_capacity(streams.len());
    for s in &streams {
        match stream_to_json(&state.db, s) {
            Ok(value) => list.push(value),
            Err(e) => {
                crate::log_error!("GET /api/v1/streams: {e}");
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "DB_ERROR",
                    "stream list unavailable",
                );
            }
        }
    }
    Json(list).into_response()
}

#[derive(Deserialize, Default)]
struct CreateStreamRequest {
    id: Option<String>,
    name: Option<String>,
    app: Option<String>,
    publish_key: Option<String>,
    play_key: Option<String>,
    stats_key: Option<String>,
}

/// Exact no-leader routing failure from `ClusterManager`.
#[cfg(feature = "cluster")]
fn cluster_leaderless_write(e: &CoordError) -> bool {
    matches!(e, CoordError::Cluster(msg) if msg == "no leader available to forward write")
}

/// Delete fallthrough: only a leaderless routing failure is retryable.
fn delete_stream_error(_e: &CoordError) -> (StatusCode, &'static str, &'static str, &'static str) {
    #[cfg(feature = "cluster")]
    if cluster_leaderless_write(_e) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "CLUSTER_UNAVAILABLE",
            "no cluster leader available",
            "Delete was not applied because no cluster leader was reachable; retry shortly",
        );
    }
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "INTERNAL_ERROR",
        "failed to disable stream",
        "Failed to disable stream",
    )
}

fn create_stream_error(e: &CoordError) -> (StatusCode, &'static str, &'static str, &'static str) {
    let timed_out = e.to_string().contains("timed out");
    if e.cluster_write_may_have_committed() {
        let code = if timed_out {
            "CLUSTER_TIMEOUT"
        } else {
            "CLUSTER_WRITE_UNKNOWN"
        };
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            code,
            "cluster write outcome is unknown",
            "Stream creation outcome is unknown and may still complete; retry with the same stream ID and any keys you supplied, and inspect a 409 before assuming success",
        );
    }
    if timed_out {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "CLUSTER_TIMEOUT",
            "cluster write timed out before dispatch",
            "Stream creation timed out before it was sent; it is safe to retry",
        );
    }
    #[cfg(feature = "cluster")]
    if cluster_leaderless_write(e) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "CLUSTER_UNAVAILABLE",
            "no cluster leader available",
            "Stream creation was not applied because no cluster leader was reachable; retry shortly",
        );
    }
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "INTERNAL_ERROR",
        "db error",
        "Failed to create stream",
    )
}
async fn handle_stream_create(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    body: Result<Json<CreateStreamRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    const PATH: &str = "/api/v1/streams";
    let peer = http_peer(&state, addr, &headers);
    if !bearer_ok(&state, &headers) {
        log_http_access(
            "POST",
            PATH,
            &peer,
            StatusCode::UNAUTHORIZED,
            "missing or invalid token",
        );
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }

    let req = match body {
        Ok(Json(req)) => req,
        // A request without a JSON Content-Type has always been treated as an
        // empty body ("missing id"); keep that contract while still reporting
        // 413/422 rejections instead of collapsing them into 400.
        Err(rejection) if rejection.status() == StatusCode::UNSUPPORTED_MEDIA_TYPE => {
            CreateStreamRequest::default()
        }
        Err(rejection) => {
            let status = rejection.status();
            let message = rejection.body_text();
            log_http_access("POST", PATH, &peer, status, &message);
            return err_json(status, "BAD_REQUEST", &message);
        }
    };
    let Some(id) = req
        .id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    else {
        log_http_access(
            "POST",
            PATH,
            &peer,
            StatusCode::BAD_REQUEST,
            "missing 'id' field",
        );
        return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Missing 'id' field");
    };
    let app = req
        .app
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "live".to_string());
    let name = req
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| id.clone());

    if !is_valid_stream_key_part(&id) {
        log_http_access(
            "POST",
            PATH,
            &peer,
            StatusCode::BAD_REQUEST,
            "invalid stream id",
        );
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "Stream id must be 1-63 characters and use only letters, numbers, dots, underscores, or hyphens",
        );
    }
    if !is_valid_stream_key_part(&app) {
        log_http_access("POST", PATH, &peer, StatusCode::BAD_REQUEST, "invalid app");
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "App must be 1-63 characters and use only letters, numbers, dots, underscores, or hyphens",
        );
    }
    if !is_valid_display_name(&name) {
        log_http_access("POST", PATH, &peer, StatusCode::BAD_REQUEST, "invalid name");
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "Name must be 1-128 characters and must not contain control characters",
        );
    }
    // Only this node's HTTP-owned marker means "a delete is in progress".
    // `deleted_streams` also carries the cluster's transient
    // force-unpublish/drain markers, which must not block creation.
    if state.sticky_deleted_streams.lock().contains(&id) {
        log_http_access(
            "POST",
            PATH,
            &peer,
            StatusCode::CONFLICT,
            "stream is being deleted",
        );
        return err_json(
            StatusCode::CONFLICT,
            "CONFLICT",
            "Stream is being deleted; try again shortly",
        );
    }

    let publish_key =
        match resolve_or_generate_access_key(req.publish_key, crate::keygen::PREFIX_PUBLISH_KEY) {
            Ok(k) => k,
            Err(AccessKeyFieldError::Invalid) => {
                log_http_access(
                    "POST",
                    PATH,
                    &peer,
                    StatusCode::BAD_REQUEST,
                    "invalid publish_key",
                );
                return err_json(
                    StatusCode::BAD_REQUEST,
                    "BAD_REQUEST",
                    &format!("publish_key: {ACCESS_KEY_VALIDATION_MSG}"),
                );
            }
            Err(AccessKeyFieldError::GenerationFailed) => {
                crate::log_error!("publish key generation failed");
                log_http_access(
                    "POST",
                    PATH,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "publish key generation failed",
                );
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Key generation failed",
                );
            }
        };
    let play_key =
        match resolve_or_generate_access_key(req.play_key, crate::keygen::PREFIX_PLAY_KEY) {
            Ok(k) => k,
            Err(AccessKeyFieldError::Invalid) => {
                log_http_access(
                    "POST",
                    PATH,
                    &peer,
                    StatusCode::BAD_REQUEST,
                    "invalid play_key",
                );
                return err_json(
                    StatusCode::BAD_REQUEST,
                    "BAD_REQUEST",
                    &format!("play_key: {ACCESS_KEY_VALIDATION_MSG}"),
                );
            }
            Err(AccessKeyFieldError::GenerationFailed) => {
                crate::log_error!("play key generation failed");
                log_http_access(
                    "POST",
                    PATH,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "play key generation failed",
                );
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Key generation failed",
                );
            }
        };
    let stats_key =
        match resolve_or_generate_access_key(req.stats_key, crate::keygen::PREFIX_STATS_KEY) {
            Ok(k) => k,
            Err(AccessKeyFieldError::Invalid) => {
                log_http_access(
                    "POST",
                    PATH,
                    &peer,
                    StatusCode::BAD_REQUEST,
                    "invalid stats_key",
                );
                return err_json(
                    StatusCode::BAD_REQUEST,
                    "BAD_REQUEST",
                    &format!("stats_key: {ACCESS_KEY_VALIDATION_MSG}"),
                );
            }
            Err(AccessKeyFieldError::GenerationFailed) => {
                crate::log_error!("stats key generation failed");
                log_http_access(
                    "POST",
                    PATH,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "stats key generation failed",
                );
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Key generation failed",
                );
            }
        };
    if !access_keys_must_be_unique(&[&publish_key, &play_key, &stats_key]) {
        log_http_access(
            "POST",
            PATH,
            &peer,
            StatusCode::BAD_REQUEST,
            "duplicate access keys",
        );
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "publish_key, play_key, and stats_key must be distinct",
        );
    }
    let s = Stream {
        id: id.clone(),
        name,
        app,
        publish_key,
        play_key,
        stats_key,
        enabled: true,
        created_at: now_ts(),
    };

    let default_viewer = match state.coordinator.create_stream(&s) {
        Ok(viewer) => viewer,
        Err(CoordError::Duplicate) => {
            log_http_access(
                "POST",
                PATH,
                &peer,
                StatusCode::CONFLICT,
                "stream id or access key already exists",
            );
            return err_json(
                StatusCode::CONFLICT,
                "CONFLICT",
                "Stream ID or access key already exists",
            );
        }
        Err(e) => {
            let (status, code, reason, message) = create_stream_error(&e);
            log_http_access("POST", PATH, &peer, status, reason);
            return err_json(status, code, message);
        }
    };

    crate::log_info!(
        "HTTP: POST /api/v1/streams from {peer} → 201 stream created id={} app={}",
        s.id,
        s.app
    );

    let body = stream_to_json_with_players(&s, vec![viewer_to_json(&default_viewer)]);
    (StatusCode::CREATED, Json(body)).into_response()
}

fn clear_http_delete_marker(state: &AppState, id: &str) {
    state.deleted_streams.lock().remove(id);
    state.sticky_deleted_streams.lock().remove(id);
}

fn mark_http_delete_sticky(state: &AppState, id: &str) {
    // Hold both sets together, in the sticky -> deleted order used by
    // `Server::prune_markers_if_due`. Ordering the two inserts alone is not
    // enough: a prune can snapshot an empty sticky set, then observe the
    // freshly inserted `deleted_streams` entry and drop it. With both locks
    // held, the prune either runs before the marker exists (nothing to drop)
    // or after both inserts (it sees the sticky entry and retains it).
    let mut sticky = state.sticky_deleted_streams.lock();
    let mut deleted = state.deleted_streams.lock();
    sticky.insert(id.to_string());
    deleted.insert(id.to_string());
}

/// Mark a delete as in progress without enrolling the stream in the RTMP drain:
/// the durable begin has not committed yet, so a later failure must not have
/// torn down live sessions.
fn mark_http_delete_in_progress(state: &AppState, id: &str) {
    state.sticky_deleted_streams.lock().insert(id.to_string());
}

/// Count the local RTMP sessions a stream-delete drain must wait for:
/// in-memory roles plus durable active rows whose authorization has not yet
/// installed its `ConnState` role.
///
/// The in-memory role set alone is not enough: an authorization in the worker
/// has already written its durable row but has not installed the role yet. A
/// delete that only counted roles would finalize in that window; the worker
/// then installs a publisher/player on a stream row that no longer exists.
fn stream_delete_local_sessions(state: &AppState, id: &str) -> (usize, usize) {
    (
        state.rtmp_bridge.live_conn_count_for_stream(id),
        state.rtmp_bridge.durable_session_count_for_stream(id),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinalizeDeleteOutcome {
    Deleted,
    /// The finalize was dispatched but its outcome is unknown: never roll back.
    Ambiguous,
    Failed,
}

async fn finalize_stream_delete(
    state: &Arc<AppState>,
    id: &str,
    rollback_to_enabled: Option<bool>,
) -> FinalizeDeleteOutcome {
    classify_finalize_delete(
        state,
        id,
        rollback_to_enabled,
        state.coordinator.finalize_delete_stream(id),
    )
}

fn classify_finalize_delete(
    state: &Arc<AppState>,
    id: &str,
    rollback_to_enabled: Option<bool>,
    result: Result<(), CoordError>,
) -> FinalizeDeleteOutcome {
    match result {
        Ok(()) => {
            clear_http_delete_marker(state, id);
            FinalizeDeleteOutcome::Deleted
        }
        Err(CoordError::NotFound) => {
            // Authoritative "row is gone" result from the coordinator (the
            // replicated state machine in cluster mode, the local DB in
            // standalone mode). A present-but-not-pending row is reported as
            // Conflict instead, so no follower-local read is needed here —
            // that read could see a stale row before the delete applies.
            clear_http_delete_marker(state, id);
            FinalizeDeleteOutcome::Deleted
        }
        Err(CoordError::Conflict) => {
            // Row still exists with `pending_delete=0` (BeginDeleteStream
            // rolled back or never committed): the stream may still be
            // enabled/publishable, so this is not a completed delete.
            clear_http_delete_marker(state, id);
            FinalizeDeleteOutcome::Failed
        }
        Err(e) if e.cluster_write_may_have_committed() => {
            // The finalize may have committed: never roll back a row that may
            // already be gone. Keep the marker and let the caller reconcile.
            FinalizeDeleteOutcome::Ambiguous
        }
        Err(_) => {
            // A synchronous DELETE that could not finalize returns 500, so
            // rolling back to the state captured before the request keeps the
            // stream usable (and keeps a previously disabled stream disabled).
            // The async path already told the caller 202: it must keep the row
            // disabled and pending so the retry loop or startup recovery can
            // finish it.
            if let Some(previous_enabled) = rollback_to_enabled {
                if matches!(state.db.stream_get(id), crate::db::DbLookup::Ok(_)) {
                    let _ = state.coordinator.set_stream_enabled(id, previous_enabled);
                }
                clear_http_delete_marker(state, id);
            }
            FinalizeDeleteOutcome::Failed
        }
    }
}

/// Keep a stream whose accepted delete could not be finalized unpublishable
/// and recoverable.
///
/// [`finalize_stream_delete`] re-enables the row on a generic error when the
/// row still exists, which also clears `pending_delete`. When the whole
/// reconciliation then gives up, the row must stay disabled after the caller
/// was told the DELETE was accepted, and the marker must survive so a process
/// restart can finish the delete instead of leaving an orphaned row forever.
///
/// Re-issue the fenced begin-delete after the failed finalize: it disables the
/// row and restores `pending_delete=1` in one identity-checked write. If the
/// begin cannot be applied, fall back to a plain disable only when the local
/// row still matches the identity captured when the delete was accepted.
fn keep_stream_disabled_after_failed_delete(
    state: &Arc<AppState>,
    id: &str,
    expected_created_at: i64,
    expected_delete_token: Option<&str>,
) {
    match state.coordinator.begin_delete_stream_expecting(
        id,
        Some(expected_created_at),
        expected_delete_token.map(str::to_owned),
    ) {
        Ok(()) => return,
        // The row is gone, or the id now belongs to a replacement: never
        // touch the replacement. Startup recovery only owns the original row.
        Err(CoordError::NotFound) | Err(CoordError::Conflict) => return,
        Err(e) => {
            crate::log_warn!(
                "HTTP: could not re-mark stream '{id}' pending after its delete failed: {e:?}"
            );
        }
    }
    let still_original = matches!(
        state.db.stream_get_with_token(id),
        crate::db::DbLookup::Ok((current, token))
            if current.created_at == expected_created_at
                && expected_delete_token.is_none_or(|expected| token == expected)
    );
    if !still_original {
        return;
    }
    // The async retry path no longer re-enables the row, so a failed begin
    // usually leaves it disabled and pending already. Do not run the generic
    // disable then: its UPDATE clears pending_delete again.
    let already_disabled_and_pending = matches!(
        state.db.stream_get(id),
        crate::db::DbLookup::Ok(stream) if !stream.enabled
    ) && state.db.stream_pending_delete(id) == Some(true);
    if already_disabled_and_pending {
        return;
    }
    // Retry the identity-fenced begin: it is the only write that sets the
    // pending marker without risking a replacement. A follower-local identity
    // check is not authoritative, so the retry must carry the expected token.
    for _ in 0..2 {
        match state.coordinator.begin_delete_stream_expecting(
            id,
            Some(expected_created_at),
            expected_delete_token.map(str::to_owned),
        ) {
            Ok(()) => return,
            Err(CoordError::NotFound) | Err(CoordError::Conflict) => return,
            Err(e) => {
                crate::log_warn!(
                    "HTTP: could not re-mark stream '{id}' pending after its delete failed: {e:?}"
                );
            }
        }
    }
    // Last resort: disable without clearing a pending marker the failed
    // finalize left behind. Never mark a possible replacement pending.
    if let Err(e) = state
        .coordinator
        .set_stream_enabled_preserving_pending_delete(id, false)
    {
        crate::log_error!(
            "HTTP: could not re-disable stream '{id}' after its delete failed: {e:?}"
        );
    }
}

/// How long to wait before logging that an async stream delete is taking
/// longer than expected. The drain loop keeps `deleted_streams` populated so
/// the poll loop can kick live sessions; after [`DELETE_DRAIN_TIMEOUT`] it
/// abandons stuck ConnState roles and finalizes anyway.
#[cfg(test)]
const DELETE_DRAIN_WARN_AFTER: Duration = Duration::from_millis(50);
#[cfg(not(test))]
const DELETE_DRAIN_WARN_AFTER: Duration = Duration::from_secs(30);
/// Cap how long delete waits for RTMP drain. Stuck ConnState roles (failed DB
/// deactivate) must not block finalize forever — abandon local roles then proceed.
#[cfg(test)]
const DELETE_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(not(test))]
const DELETE_DRAIN_TIMEOUT: Duration = Duration::from_secs(300);
/// How often to re-query peers for live sessions while draining. Local counts
/// are cheap and checked every 50 ms, but each remote query is a fresh
/// authenticated control-plane round trip per peer, so it is paced instead of
/// being issued on every local iteration.
const REMOTE_DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Remote RTMP sessions for `id`, or 0 outside cluster mode.
#[cfg(feature = "cluster")]
async fn remote_stream_sessions(state: &AppState, id: &str) -> u64 {
    match state.coordinator.cluster_manager() {
        Some(mgr) => mgr.remote_stream_session_count(id).await,
        None => 0,
    }
}

#[cfg(not(feature = "cluster"))]
async fn remote_stream_sessions(_state: &AppState, _id: &str) -> u64 {
    0
}

/// Answer `202 deleting` and reconcile an ambiguous delete in the background.
fn accept_delete_for_reconcile(
    state: &Arc<AppState>,
    id: &str,
    expected_created_at: i64,
    expected_delete_token: Option<String>,
) -> Response {
    let state_bg = Arc::clone(state);
    let id_bg = id.to_string();
    tokio::spawn(async move {
        wait_and_finalize_stream_delete(
            state_bg,
            id_bg,
            expected_created_at,
            expected_delete_token,
        )
        .await;
    });
    (StatusCode::ACCEPTED, Json(json!({"status": "deleting"}))).into_response()
}

async fn wait_and_finalize_stream_delete(
    state: Arc<AppState>,
    id: String,
    expected_created_at: i64,
    expected_delete_token: Option<String>,
) {
    let started = Instant::now();
    let mut last_warn = started;
    let mut last_remote_poll = started;
    let mut remote = remote_stream_sessions(&state, &id).await;
    loop {
        let (local, durable) = stream_delete_local_sessions(&state, &id);
        if last_remote_poll.elapsed() >= REMOTE_DRAIN_POLL_INTERVAL {
            remote = remote_stream_sessions(&state, &id).await;
            last_remote_poll = Instant::now();
        }
        if local == 0 && durable == 0 && remote == 0 {
            break;
        }
        if started.elapsed() >= DELETE_DRAIN_TIMEOUT {
            crate::log_error!(
                "Delete drain timed out for stream '{id}' after {}s \
                 (local={local} durable={durable} remote={remote}); \
                 abandoning local roles and finalizing",
                DELETE_DRAIN_TIMEOUT.as_secs().max(1)
            );
            state.rtmp_bridge.abandon_roles_for_stream(&id);
            break;
        }
        if last_warn.elapsed() >= DELETE_DRAIN_WARN_AFTER {
            crate::log_warn!(
                "Still deleting stream '{id}' — stream stays disabled; \
                 waiting for {local} local + {durable} durable + {remote} remote \
                 RTMP session(s) to drain"
            );
            last_warn = Instant::now();
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // Re-issue the (idempotent) begin-delete before each finalize attempt:
    // the original write can be dropped by the leader after the caller-side
    // timeout, and a single failed finalize used to abandon the accepted
    // delete while the stream stayed enabled.
    const FINALIZE_ATTEMPTS: usize = 6;
    const FINALIZE_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(750);
    let mut attempt = 1usize;
    loop {
        // Never touch a replacement created with the same id after the
        // original row was deleted: the identity is carried in the replicated
        // command so the check happens atomically with the mutation, and this
        // local read only short-circuits with a clear log message.
        match &state.db.stream_get_with_token(&id) {
            crate::db::DbLookup::Missing => {
                clear_http_delete_marker(&state, &id);
                return;
            }
            crate::db::DbLookup::Ok((current, token))
                if current.created_at != expected_created_at
                    || expected_delete_token
                        .as_deref()
                        .is_some_and(|expected| token != expected) =>
            {
                crate::log_warn!(
                    "HTTP: stream '{id}' was replaced while its delete was reconciling; \
                     leaving the replacement untouched"
                );
                clear_http_delete_marker(&state, &id);
                return;
            }
            // A failed local read is not evidence of a replacement: the
            // replicated command still carries the expected identity, so keep
            // retrying until the row is readable or the attempts are spent.
            crate::db::DbLookup::Failed | crate::db::DbLookup::Ok(_) => {}
        }
        match state.coordinator.begin_delete_stream_expecting(
            &id,
            Some(expected_created_at),
            expected_delete_token.clone(),
        ) {
            Ok(()) | Err(CoordError::NotFound) => {}
            Err(CoordError::Conflict) => {
                crate::log_warn!(
                    "HTTP: stream '{id}' was recreated before its delete applied; \
                     leaving the replacement untouched"
                );
                clear_http_delete_marker(&state, &id);
                return;
            }
            Err(e) => {
                crate::log_warn!("HTTP: re-issuing begin_delete for stream '{id}' failed: {e:?}")
            }
        }
        match finalize_stream_delete(&state, &id, None).await {
            FinalizeDeleteOutcome::Deleted => {
                crate::log_info!("HTTP: stream '{id}' deleted after RTMP drain");
                break;
            }
            FinalizeDeleteOutcome::Ambiguous | FinalizeDeleteOutcome::Failed
                if attempt < FINALIZE_ATTEMPTS =>
            {
                attempt += 1;
                // `finalize_stream_delete` clears the marker on a conflict, so
                // keep the stream disabled while the retry loop runs; an
                // ambiguous outcome is retried too.
                mark_http_delete_sticky(&state, &id);
                tokio::time::sleep(FINALIZE_RETRY_DELAY).await;
            }
            FinalizeDeleteOutcome::Ambiguous | FinalizeDeleteOutcome::Failed => {
                // The accepted delete must never leave the stream publishable:
                // re-disable it, restore the pending marker and release the
                // in-memory HTTP marker.
                keep_stream_disabled_after_failed_delete(
                    &state,
                    &id,
                    expected_created_at,
                    expected_delete_token.as_deref(),
                );
                clear_http_delete_marker(&state, &id);
                crate::log_error!(
                    "HTTP: failed to finalize delete for stream '{id}' after {FINALIZE_ATTEMPTS} attempts; \
                     the stream stays disabled and pending so startup recovery or a later DELETE retries"
                );
                break;
            }
        }
    }
}

async fn handle_stream_delete(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    if !bearer_ok(&state, &headers) {
        log_http_access(
            "DELETE",
            "/api/v1/streams/:id",
            &peer,
            StatusCode::UNAUTHORIZED,
            "missing or invalid token",
        );
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    if !is_valid_stream_key_part(&id) {
        // `id` is not yet validated here and may contain control characters
        // decoded from the URL, so it must not be interpolated into the log.
        log_http_access(
            "DELETE",
            "/api/v1/streams/<invalid>",
            &peer,
            StatusCode::BAD_REQUEST,
            "invalid stream id",
        );
        return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid stream id");
    }
    let path = format!("/api/v1/streams/{id}");
    // Only this node's HTTP-owned marker means "a delete is already in
    // progress". `deleted_streams` also carries the cluster's transient
    // force-unpublish/drain markers; those must not short-circuit the delete,
    // or the stream row would survive an accepted delete.
    if state.sticky_deleted_streams.lock().contains(&id) {
        log_http_access(
            "DELETE",
            &path,
            &peer,
            StatusCode::ACCEPTED,
            "stream delete already in progress",
        );
        return (StatusCode::ACCEPTED, Json(json!({"status": "deleting"}))).into_response();
    }
    let (expected_created_at, expected_delete_token, previously_enabled) =
        match state.db.stream_get_with_token(&id) {
            DbLookup::Missing => {
                log_http_access(
                    "DELETE",
                    &path,
                    &peer,
                    StatusCode::NOT_FOUND,
                    "stream not found",
                );
                return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
            }
            DbLookup::Failed => {
                log_http_access(
                    "DELETE",
                    &path,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "db error",
                );
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Failed to load stream",
                );
            }
            DbLookup::Ok((stream, token)) => (stream.created_at, Some(token), stream.enabled),
        };

    mark_http_delete_in_progress(&state, &id);
    let delete_token = expected_delete_token.clone();
    if let Err(e) = state.coordinator.begin_delete_stream_expecting(
        &id,
        Some(expected_created_at),
        expected_delete_token.clone(),
    ) {
        // The row is gone as far as the coordinator is concerned (a cluster
        // follower's local read at the check above can lag behind the leader):
        // the resource simply does not exist, so answer 404 like the
        // `DbLookup::Missing` arm does instead of a retryable server error.
        if matches!(&e, CoordError::NotFound) {
            clear_http_delete_marker(&state, &id);
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::NOT_FOUND,
                "stream not found",
            );
            return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
        }
        if matches!(&e, CoordError::Conflict) {
            // The id now belongs to a replacement created after this delete
            // was accepted: the original row is already gone, and the
            // authoritative apply refused to disable the new one.
            clear_http_delete_marker(&state, &id);
            crate::log_warn!(
                "HTTP: stream '{id}' was recreated before its delete applied; \
                 leaving the replacement untouched"
            );
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::NOT_FOUND,
                "stream not found",
            );
            return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
        }
        if e.cluster_write_may_have_committed() {
            // The begin may still commit: enroll the stream now and reconcile,
            // instead of tearing down sessions for a delete that was refused.
            mark_http_delete_sticky(&state, &id);
            crate::log_warn!(
                "HTTP: DELETE /api/v1/streams/{id} begin_delete outcome is unknown; \
                 reconciling via background finalize"
            );
            return accept_delete_for_reconcile(&state, &id, expected_created_at, delete_token);
        }
        clear_http_delete_marker(&state, &id);
        let (status, code, reason, message) = delete_stream_error(&e);
        log_http_access("DELETE", &path, &peer, status, reason);
        return err_json(status, code, message);
    }
    // The durable begin committed: only now enroll the stream in the RTMP
    // drain. A definitive begin failure above therefore never disconnects a
    // live publisher/player for a delete that was not applied.
    mark_http_delete_sticky(&state, &id);
    #[cfg(feature = "cluster")]
    if let Some(mgr) = state.coordinator.cluster_manager() {
        mgr.broadcast_drain_stream(&id).await;
    }

    let (local, durable) = stream_delete_local_sessions(&state, &id);
    let remote = remote_stream_sessions(&state, &id).await;
    if local == 0 && durable == 0 && remote == 0 {
        return match finalize_stream_delete(&state, &id, Some(previously_enabled)).await {
            FinalizeDeleteOutcome::Deleted => {
                crate::log_info!(
                    "HTTP: DELETE /api/v1/streams/{id} from {peer} → 200 stream deleted"
                );
                Json(json!({"status": "deleted"})).into_response()
            }
            FinalizeDeleteOutcome::Ambiguous => {
                // Do not roll back; answer 202 and reconcile in the background.
                accept_delete_for_reconcile(&state, &id, expected_created_at, delete_token)
            }
            FinalizeDeleteOutcome::Failed => {
                log_http_access(
                    "DELETE",
                    &path,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to delete stream",
                );
                err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Failed to delete stream",
                )
            }
        };
    }

    crate::log_info!(
        "HTTP: DELETE /api/v1/streams/{id} from {peer} → 202 deleting (draining RTMP)"
    );
    let state_bg = Arc::clone(&state);
    let id_bg = id.clone();
    tokio::spawn(async move {
        wait_and_finalize_stream_delete(
            state_bg,
            id_bg,
            expected_created_at,
            expected_delete_token.clone(),
        )
        .await;
    });
    (StatusCode::ACCEPTED, Json(json!({"status": "deleting"}))).into_response()
}

async fn handle_stream_players_list(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    if !is_valid_stream_key_part(&id) {
        return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid stream id");
    }
    match state.db.stream_get(&id) {
        DbLookup::Missing => {
            return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
        }
        DbLookup::Failed => {
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "Failed to load stream",
            );
        }
        DbLookup::Ok(_) => {}
    }
    let viewers = match state.db.viewer_list_checked(&id) {
        Ok(viewers) => viewers,
        Err(e) => {
            crate::log_error!("GET /api/v1/streams/{id}/players: {e}");
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "DB_ERROR",
                "player list unavailable",
            );
        }
    };
    let list: Vec<Value> = viewers.iter().map(viewer_to_json).collect();
    Json(list).into_response()
}

#[derive(Deserialize, Default)]
struct CreatePlayerRequest {
    name: Option<String>,
    play_key: Option<String>,
}

async fn handle_stream_player_create(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<CreatePlayerRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    if !bearer_ok(&state, &headers) {
        log_http_access(
            "POST",
            "/api/v1/streams/:id/players",
            &peer,
            StatusCode::UNAUTHORIZED,
            "missing or invalid token",
        );
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    if !is_valid_stream_key_part(&id) {
        // `id` is not yet validated here and may contain control characters
        // decoded from the URL, so it must not be interpolated into the log.
        log_http_access(
            "POST",
            "/api/v1/streams/<invalid>/players",
            &peer,
            StatusCode::BAD_REQUEST,
            "invalid stream id",
        );
        return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid stream id");
    }
    let path = format!("/api/v1/streams/{id}/players");
    // Only this node's HTTP-owned marker means "a delete is in progress".
    // `deleted_streams` also carries the cluster's transient
    // force-unpublish/drain markers, which must not block play-key creation.
    if state.sticky_deleted_streams.lock().contains(&id) {
        log_http_access(
            "POST",
            &path,
            &peer,
            StatusCode::CONFLICT,
            "stream is being deleted",
        );
        return err_json(
            StatusCode::CONFLICT,
            "CONFLICT",
            "Stream is being deleted; try again shortly",
        );
    }
    let stream = match state.db.stream_get(&id) {
        DbLookup::Ok(s) => s,
        DbLookup::Missing => {
            log_http_access(
                "POST",
                &path,
                &peer,
                StatusCode::NOT_FOUND,
                "stream not found",
            );
            return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
        }
        DbLookup::Failed => {
            log_http_access(
                "POST",
                &path,
                &peer,
                StatusCode::INTERNAL_SERVER_ERROR,
                "db error",
            );
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "Failed to load stream",
            );
        }
    };

    let req = match body {
        Ok(Json(req)) => req,
        // A request without a JSON Content-Type has always been treated as an
        // empty body; keep that contract while reporting malformed JSON with
        // the API's error envelope instead of axum's plain-text rejection.
        Err(rejection) if rejection.status() == StatusCode::UNSUPPORTED_MEDIA_TYPE => {
            CreatePlayerRequest::default()
        }
        Err(rejection) => {
            let status = rejection.status();
            let message = rejection.body_text();
            log_http_access("POST", &path, &peer, status, &message);
            return err_json(status, "BAD_REQUEST", &message);
        }
    };
    let slot = state.db.viewer_list(&id).len() + 1;
    let name = req
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("Player {slot}"));
    if !is_valid_display_name(&name) {
        log_http_access(
            "POST",
            &path,
            &peer,
            StatusCode::BAD_REQUEST,
            "invalid name",
        );
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "Name must be 1-128 characters and must not contain control characters",
        );
    }

    let play_key =
        match resolve_or_generate_access_key(req.play_key, crate::keygen::PREFIX_PLAY_KEY) {
            Ok(k) => k,
            Err(AccessKeyFieldError::Invalid) => {
                log_http_access(
                    "POST",
                    &path,
                    &peer,
                    StatusCode::BAD_REQUEST,
                    "invalid play_key",
                );
                return err_json(
                    StatusCode::BAD_REQUEST,
                    "BAD_REQUEST",
                    &format!("play_key: {ACCESS_KEY_VALIDATION_MSG}"),
                );
            }
            Err(AccessKeyFieldError::GenerationFailed) => {
                crate::log_error!("play key generation failed");
                log_http_access(
                    "POST",
                    &path,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "play key generation failed",
                );
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Key generation failed",
                );
            }
        };
    if play_key == stream.publish_key
        || play_key == stream.stats_key
        || play_key == stream.play_key
        || state.db.access_key_globally_in_use(&play_key)
        || state
            .db
            .viewer_list(&id)
            .iter()
            .any(|v| v.play_key == play_key)
    {
        log_http_access(
            "POST",
            &path,
            &peer,
            StatusCode::CONFLICT,
            "play_key already in use",
        );
        return err_json(
            StatusCode::CONFLICT,
            "CONFLICT",
            "play_key already in use for this stream or conflicts with another access key",
        );
    }
    let Some(viewer) = create_viewer_row(&stream.id, &name, &play_key, now_ts()) else {
        crate::log_error!("viewer id generation failed");
        log_http_access(
            "POST",
            &path,
            &peer,
            StatusCode::INTERNAL_SERVER_ERROR,
            "viewer id generation failed",
        );
        return err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "Key generation failed",
        );
    };
    match state.coordinator.create_viewer(&viewer) {
        Ok(()) => {}
        Err(CoordError::Duplicate) => {
            log_http_access(
                "POST",
                &path,
                &peer,
                StatusCode::CONFLICT,
                "play key already in use",
            );
            return err_json(StatusCode::CONFLICT, "CONFLICT", "play_key already in use");
        }
        // The DB-side guard rejects a parent that went pending-delete after
        // the marker check above, so the delete race still ends in the same
        // 409 the marker check returns.
        Err(CoordError::Conflict) => {
            log_http_access(
                "POST",
                &path,
                &peer,
                StatusCode::CONFLICT,
                "stream is being deleted",
            );
            return err_json(
                StatusCode::CONFLICT,
                "CONFLICT",
                "Stream is being deleted; try again shortly",
            );
        }
        Err(_) => {
            log_http_access(
                "POST",
                &path,
                &peer,
                StatusCode::INTERNAL_SERVER_ERROR,
                "db error",
            );
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "Failed to create play key",
            );
        }
    }

    crate::log_info!(
        "HTTP: POST /api/v1/streams/{}/players from {peer} → 201 play key created name={}",
        stream.id,
        viewer.name
    );
    (StatusCode::CREATED, Json(viewer_to_json(&viewer))).into_response()
}

async fn handle_stream_player_delete(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    Path((id, player_id)): Path<(String, String)>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    if !bearer_ok(&state, &headers) {
        log_http_access(
            "DELETE",
            "/api/v1/streams/:id/players/:player_id",
            &peer,
            StatusCode::UNAUTHORIZED,
            "missing or invalid token",
        );
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    if !is_valid_stream_key_part(&id) {
        // `id` is not yet validated here and may contain control characters
        // decoded from the URL, so it must not be interpolated into the log.
        log_http_access(
            "DELETE",
            "/api/v1/streams/<invalid>/players/:player_id",
            &peer,
            StatusCode::BAD_REQUEST,
            "invalid stream id",
        );
        return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid stream id");
    }
    if !is_valid_access_key(&player_id) {
        // `player_id` is not yet validated here and may contain control
        // characters decoded from the URL, so it must not be interpolated
        // into the log.
        log_http_access(
            "DELETE",
            &format!("/api/v1/streams/{id}/players/<invalid>"),
            &peer,
            StatusCode::BAD_REQUEST,
            "invalid player id",
        );
        return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid player id");
    }
    let path = format!("/api/v1/streams/{id}/players/{player_id}");
    let stream = match state.db.stream_get(&id) {
        DbLookup::Missing => {
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::NOT_FOUND,
                "stream not found",
            );
            return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
        }
        DbLookup::Failed => {
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::INTERNAL_SERVER_ERROR,
                "db error",
            );
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "Failed to load stream",
            );
        }
        DbLookup::Ok(stream) => stream,
    };
    let viewer = match state.db.viewer_get(&id, &player_id) {
        DbLookup::Missing => {
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::NOT_FOUND,
                "player not found",
            );
            return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Player not found");
        }
        DbLookup::Failed => {
            let status = StatusCode::INTERNAL_SERVER_ERROR;
            log_http_access("DELETE", &path, &peer, status, "db error");
            return err_json(status, "INTERNAL_ERROR", "Failed to load player");
        }
        DbLookup::Ok(viewer) => viewer,
    };
    let viewers = match state.db.viewer_list_checked(&id) {
        Ok(viewers) => viewers,
        Err(e) => {
            crate::log_error!("DELETE player: viewer_list({id}): {e}");
            let status = StatusCode::INTERNAL_SERVER_ERROR;
            log_http_access("DELETE", &path, &peer, status, "db error");
            return err_json(status, "INTERNAL_ERROR", "Failed to load play keys");
        }
    };
    if viewers.len() <= 1 {
        log_http_access(
            "DELETE",
            &path,
            &peer,
            StatusCode::BAD_REQUEST,
            "cannot delete last play key",
        );
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "Cannot delete the last play key for a stream",
        );
    }
    // The default viewer row is created with the stream's own play_key, and
    // `streams.play_key` keeps advertising that value to API clients. Deleting
    // the row would make the advertised key unusable for playback while
    // `streams.play_key` keeps it reserved globally (and `POST .../players`
    // refuses to re-create it), permanently breaking the stream's default
    // credential. Refuse instead of leaving that inconsistent state.
    if viewer.play_key == stream.play_key {
        log_http_access(
            "DELETE",
            &path,
            &peer,
            StatusCode::CONFLICT,
            "cannot delete default play key",
        );
        return err_json(
            StatusCode::CONFLICT,
            "CONFLICT",
            "Cannot delete the stream's default play key",
        );
    }
    match state.coordinator.delete_viewer(&id, &player_id) {
        Ok(()) => {
            state
                .revoked_viewers
                .lock()
                .insert(player_id.clone(), Instant::now());
            state.db.players_deactivate_for_viewer(&player_id);
            #[cfg(feature = "cluster")]
            if let Some(mgr) = state.coordinator.cluster_manager() {
                mgr.broadcast_revoke_viewer(&player_id).await;
            }
            crate::log_info!(
                "HTTP: DELETE /api/v1/streams/{id}/players/{player_id} from {peer} → 200 play key revoked"
            );
            Json(json!({"status": "deleted"})).into_response()
        }
        Err(CoordError::NotFound) => {
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::NOT_FOUND,
                "player not found",
            );
            err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Player not found")
        }
        Err(CoordError::Conflict) => {
            // Concurrent last-viewer delete races serialize in Raft; the loser
            // must see the same client error as the precheck, not a 500.
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::BAD_REQUEST,
                "cannot delete last play key",
            );
            err_json(
                StatusCode::BAD_REQUEST,
                "BAD_REQUEST",
                "Cannot delete the last play key for a stream",
            )
        }
        Err(_) => {
            log_http_access(
                "DELETE",
                &path,
                &peer,
                StatusCode::INTERNAL_SERVER_ERROR,
                "db error",
            );
            err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "Failed to delete play key",
            )
        }
    }
}

async fn handle_stream_stats(
    State(state): State<Arc<AppState>>,
    addr: ClientAddr,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<KeyQuery>,
) -> Response {
    let peer = http_peer(&state, addr, &headers);
    let bearer = bearer_ok(&state, &headers);
    if !is_valid_stream_key_part(&id) {
        // `id` is not yet validated here and may contain control characters
        // decoded from the URL, so it must not be interpolated into the log.
        const PATH: &str = "/api/v1/streams/<invalid>/stats";
        if bearer {
            log_http_access(
                "GET",
                PATH,
                &peer,
                StatusCode::BAD_REQUEST,
                "invalid stream id",
            );
            return err_json(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid stream id");
        }
        log_http_access("GET", PATH, &peer, StatusCode::OK, "invalid stream id");
        return public_stats_offline_response();
    }
    let path = format!("/api/v1/streams/{id}/stats");
    if bearer {
        match state.db.stats_stream_get(&id) {
            DbLookup::Ok(_) => {
                log_http_access("GET", &path, &peer, StatusCode::OK, "bearer");
                #[cfg(feature = "cluster")]
                {
                    if let Some(mgr) = state.coordinator.cluster_manager() {
                        let owner = state.db.stream_owner_get(&id);
                        let local_owner = owner
                            .as_ref()
                            .map(|o| o.owner_node_id == mgr.node_id())
                            .unwrap_or(true);
                        if !local_owner
                            && let Some((proxied, _read_budget)) = mgr.proxy_stream_stats(&id).await
                        {
                            let (pubs, players) = state.db.stats_sessions(Some(&id));
                            let mut body = json!(full_stats(&pubs, &players));
                            if let Some(obj) = body.as_object_mut() {
                                obj.insert("cluster_proxy".into(), proxied);
                                obj.insert(
                                    "owner_node_id".into(),
                                    json!(owner.map(|o| o.owner_node_id)),
                                );
                            }
                            return Json(body).into_response();
                        }
                        let (pubs, players) = state.db.stats_sessions(Some(&id));
                        let mut body = json!(full_stats(&pubs, &players));
                        if let Some(obj) = body.as_object_mut() {
                            obj.insert(
                                "owner_node_id".into(),
                                json!(owner.map(|o| o.owner_node_id)),
                            );
                        }
                        return Json(body).into_response();
                    }
                }
                return stream_stats_response(&state.db, &id);
            }
            DbLookup::Missing => {
                log_http_access(
                    "GET",
                    &path,
                    &peer,
                    StatusCode::NOT_FOUND,
                    "stream not found",
                );
                return err_json(StatusCode::NOT_FOUND, "NOT_FOUND", "Stream not found");
            }
            DbLookup::Failed => {
                log_http_access(
                    "GET",
                    &path,
                    &peer,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "db error",
                );
                return err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Failed to load stream",
                );
            }
        }
    }
    let start = Instant::now();
    if stats_key_lookup(&state, &q.key, Some(&id)).is_none() {
        log_http_access("GET", &path, &peer, StatusCode::OK, "invalid stats key");
        return pace_public_stats(start, public_stats_offline_response()).await;
    }
    let live = public_stats_response(&state.db, &id);
    let offline = if live.is_some() { "" } else { " offline" };
    log_http_access(
        "GET",
        &path,
        &peer,
        StatusCode::OK,
        &format!("stream='{id}'{offline}"),
    );
    match live {
        Some(response) => response,
        None => pace_public_stats(start, public_stats_offline_response()).await,
    }
}

// ---------- cluster management ----------

async fn handle_cluster_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return Json(mgr.cluster_status_json()).into_response();
        }
    }
    Json(json!({ "enabled": false })).into_response()
}

async fn handle_cluster_nodes(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return Json(mgr.nodes_info()).into_response();
        }
    }
    Json(json!([])).into_response()
}

async fn handle_cluster_streams(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return Json(mgr.streams_info()).into_response();
        }
    }
    // Standalone: surface local streams with null ownership.
    let list: Vec<Value> = state
        .db
        .stream_list()
        .into_iter()
        .map(|s| {
            json!({
                "stream_id": s.id,
                "owner_node_id": null,
                "epoch": null,
                "subscribed_nodes": [],
                "standby_nodes": [],
                "cluster_players": state.db.player_list(Some(&s.id)).iter().filter(|p| p.active).count(),
            })
        })
        .collect();
    Json(list).into_response()
}

async fn handle_cluster_drain_node(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return match mgr.drain_node(id).await {
                Ok(()) => Json(json!({"status": "draining", "node_id": id})).into_response(),
                Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, "CLUSTER_ERROR", &e),
            };
        }
    }
    let _ = id;
    err_json(
        StatusCode::BAD_REQUEST,
        "CLUSTER_DISABLED",
        "Clustering is not enabled",
    )
}

async fn handle_cluster_resume_node(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return match mgr.resume_node(id).await {
                Ok(()) => Json(json!({"status": "ready", "node_id": id})).into_response(),
                Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, "CLUSTER_ERROR", &e),
            };
        }
    }
    let _ = id;
    err_json(
        StatusCode::BAD_REQUEST,
        "CLUSTER_DISABLED",
        "Clustering is not enabled",
    )
}

async fn handle_cluster_promote_node(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return match mgr.promote_learner(id).await {
                Ok(()) => Json(json!({"status": "promoted", "node_id": id})).into_response(),
                Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, "CLUSTER_ERROR", &e),
            };
        }
    }
    let _ = id;
    err_json(
        StatusCode::BAD_REQUEST,
        "CLUSTER_DISABLED",
        "Clustering is not enabled",
    )
}

async fn handle_cluster_remove_node(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return match mgr.remove_peer(id).await {
                Ok(()) => Json(json!({"status": "removed", "node_id": id})).into_response(),
                Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, "CLUSTER_ERROR", &e),
            };
        }
    }
    let _ = id;
    err_json(
        StatusCode::BAD_REQUEST,
        "CLUSTER_DISABLED",
        "Clustering is not enabled",
    )
}

#[derive(Debug, Deserialize)]
struct JoinProofRequest {
    node_id: u64,
    control_addr: String,
    media_addr: String,
}

async fn handle_cluster_join_proof(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Json<JoinProofRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    if !bearer_ok(&state, &headers) {
        return err_json(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Missing or invalid token",
        );
    }
    let req = match body {
        Ok(Json(req)) => req,
        // An absent or non-JSON body keeps the documented 400 "missing body"
        // answer; malformed JSON reports the API error envelope.
        Err(rejection) if rejection.status() == StatusCode::UNSUPPORTED_MEDIA_TYPE => {
            return err_json(
                StatusCode::BAD_REQUEST,
                "BAD_REQUEST",
                "Missing request body",
            );
        }
        Err(rejection) => {
            let status = rejection.status();
            let message = rejection.body_text();
            return err_json(status, "BAD_REQUEST", &message);
        }
    };
    if req.node_id == 0 {
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "node_id must be a positive integer",
        );
    }
    if req.control_addr.trim().is_empty() || req.media_addr.trim().is_empty() {
        return err_json(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "control_addr and media_addr are required",
        );
    }
    #[cfg(feature = "cluster")]
    {
        if let Some(mgr) = state.coordinator.cluster_manager() {
            return match mgr.mint_join_proof(
                req.node_id,
                req.control_addr.trim(),
                req.media_addr.trim(),
            ) {
                Ok(proof) => Json(json!({
                    "node_id": req.node_id,
                    "control_addr": req.control_addr.trim(),
                    "media_addr": req.media_addr.trim(),
                    "proof": proof,
                }))
                .into_response(),
                Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, "CLUSTER_ERROR", &e),
            };
        }
    }
    err_json(
        StatusCode::BAD_REQUEST,
        "CLUSTER_DISABLED",
        "Clustering is not enabled",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtmp_bridge::RtmpEventHandler;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[cfg(feature = "cluster")]
    #[test]
    fn ambiguous_create_stream_reports_a_retryable_503() {
        let prefix = crate::state::AMBIGUOUS_CLUSTER_WRITE_PREFIX;
        let ambiguous = CoordError::Cluster(format!("{prefix}client write send: connection reset"));
        let (status, code, reason, message) = create_stream_error(&ambiguous);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(code, "CLUSTER_WRITE_UNKNOWN");
        assert_eq!(reason, "cluster write outcome is unknown");
        assert!(message.contains("may still complete"));
        assert!(message.contains("same stream ID"));
        let timeout = CoordError::Cluster(format!("{prefix}raft write: timed out"));
        let (status, code, reason, message) = create_stream_error(&timeout);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(code, "CLUSTER_TIMEOUT");
        assert_eq!(reason, "cluster write outcome is unknown");
        assert!(message.contains("may still complete"));
        let (status, code, reason, message) = create_stream_error(&CoordError::Db);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(code, "INTERNAL_ERROR");
        assert_eq!(reason, "db error");
        assert_eq!(message, "Failed to create stream");
        let before = CoordError::Cluster("control connect to leader timed out".into());
        let (status, code, reason, message) = create_stream_error(&before);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(code, "CLUSTER_TIMEOUT");
        assert_eq!(reason, "cluster write timed out before dispatch");
        assert!(message.contains("safe to retry"));
        let unavailable = CoordError::Cluster("no leader available to forward write".into());
        let (status, code, reason, message) = create_stream_error(&unavailable);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(code, "CLUSTER_UNAVAILABLE");
        assert_eq!(reason, "no cluster leader available");
        assert!(message.contains("retry shortly"));
    }
    #[cfg(feature = "cluster")]
    #[test]
    fn cluster_leaderless_classifier_is_narrow() {
        let unavailable = CoordError::Cluster("no leader available to forward write".into());
        assert!(cluster_leaderless_write(&unavailable));
        assert!(!cluster_leaderless_write(&CoordError::Db));
        assert!(!cluster_leaderless_write(&CoordError::Cluster(
            "control connect to leader timed out".into()
        )));
        assert!(!cluster_leaderless_write(&CoordError::Cluster(
            "API token unavailable for cluster admin write".into()
        )));
        assert!(!cluster_leaderless_write(&CoordError::Cluster(
            "key must be a string".into()
        )));
        let ambiguous = CoordError::Cluster(format!(
            "{}raft write: connection reset by peer",
            crate::state::AMBIGUOUS_CLUSTER_WRITE_PREFIX
        ));
        assert!(!cluster_leaderless_write(&ambiguous));
    }
    #[cfg(feature = "cluster")]
    #[test]
    fn leaderless_delete_reports_a_retryable_503() {
        let unavailable = CoordError::Cluster("no leader available to forward write".into());
        let (status, code, reason, message) = delete_stream_error(&unavailable);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(code, "CLUSTER_UNAVAILABLE");
        assert_eq!(reason, "no cluster leader available");
        assert!(message.contains("retry shortly"));
    }
    #[test]
    fn delete_stream_db_error_keeps_the_generic_500() {
        let (status, code, reason, message) = delete_stream_error(&CoordError::Db);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(code, "INTERNAL_ERROR");
        assert_eq!(reason, "failed to disable stream");
        assert_eq!(message, "Failed to disable stream");
    }
    fn test_state(api_token: &str) -> Arc<AppState> {
        test_state_with_config(ServerConfig {
            api_token: api_token.to_string(),
            ..Default::default()
        })
    }

    fn test_state_with_config(config: ServerConfig) -> Arc<AppState> {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let deleted_streams = Arc::new(Mutex::new(HashSet::new()));
        let rtmp_bridge = Arc::new(DbRtmpBridge::new(
            Arc::clone(&db),
            Arc::clone(&deleted_streams),
        ));
        let api_token = Arc::new(parking_lot::RwLock::new(config.api_token.clone()));
        Arc::new(AppState {
            db: Arc::clone(&db),
            config,
            api_token,
            rtmp_bridge,
            coordinator: Arc::new(crate::state::StateCoordinator::standalone(Arc::clone(&db))),
            deleted_streams,
            sticky_deleted_streams: Arc::new(Mutex::new(HashSet::new())),
            revoked_viewers: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn bearer(token: &str) -> (&'static str, String) {
        ("Authorization", format!("Bearer {token}"))
    }

    #[tokio::test]
    async fn empty_api_token_always_denies() {
        let app = router(test_state(""));
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer anything")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn xml_escape_handles_reserved_chars() {
        assert_eq!(xml_escape("<a&b>\"'"), "&lt;a&amp;b&gt;&quot;&apos;");
    }

    #[test]
    fn stream_create_validation_helpers_reject_unsafe_values() {
        assert!(is_valid_access_key("live.main_1_with_sufficient_length_ok"));
        assert!(is_valid_access_key("custom_pub_key_with_enough_chars"));
        assert!(is_valid_access_key(&"a".repeat(63)));
        assert!(!is_valid_access_key(""));
        assert!(!is_valid_access_key("too_short"));
        assert!(!is_valid_access_key(
            "-starts-with-hyphen-but-long-enough-here"
        ));
        assert!(!is_valid_access_key("bad/id"));
        assert!(!is_valid_access_key(&"a".repeat(64)));

        assert!(is_valid_stream_key_part("live.main_1"));
        assert!(!is_valid_stream_key_part("bad/id"));

        assert!(is_valid_display_name("Main Stream"));
        assert!(!is_valid_display_name("bad\nname"));

        assert!(access_keys_must_be_unique(&["a", "b", "c"]));
        assert!(!access_keys_must_be_unique(&["a", "a"]));
    }

    #[tokio::test]
    async fn health_requires_no_auth() {
        let app = router(test_state("a-strong-random-secret-value"));
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn health_reports_rtmps_capability_with_bearer() {
        let config = ServerConfig {
            api_token: "a-strong-random-secret-value".to_string(),
            rtmp_bind: "0.0.0.0:1935".to_string(),
            tls_enabled: true,
            rtmps_bind: "0.0.0.0:1936".to_string(),
            ..Default::default()
        };
        let db = Arc::new(Db::open(":memory:").unwrap());
        let deleted_streams = Arc::new(Mutex::new(HashSet::new()));
        let rtmp_bridge = Arc::new(DbRtmpBridge::new(
            Arc::clone(&db),
            Arc::clone(&deleted_streams),
        ));
        let state = Arc::new(AppState {
            db: Arc::clone(&db),
            api_token: Arc::new(parking_lot::RwLock::new(config.api_token.clone())),
            config,
            rtmp_bridge,
            coordinator: Arc::new(crate::state::StateCoordinator::standalone(Arc::clone(&db))),
            deleted_streams,
            sticky_deleted_streams: Arc::new(Mutex::new(HashSet::new())),
            revoked_viewers: Arc::new(Mutex::new(HashMap::new())),
        });
        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["rtmp_port"], 1935);
        assert_eq!(json["rtmps_enabled"], true);
        assert_eq!(json["rtmps_port"], 1936);
    }

    #[tokio::test]
    async fn health_public_response_is_minimal() {
        let app = router(test_state("a-strong-random-secret-value"));
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert!(json.get("rtmp_port").is_none());
    }

    #[tokio::test]
    async fn streams_list_requires_bearer_token() {
        let app = router(test_state("a-strong-random-secret-value"));
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn create_stream_rejects_invalid_fields() {
        let app = router(test_state("a-strong-random-secret-value"));

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"bad/id","app":"live"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"ok","app":"bad/app"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn create_stream_accepts_custom_keys() {
        let app = router(test_state("a-strong-random-secret-value"));

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"id":"customkeys","publish_key":"my_pub_key_with_sufficient_length_01","play_key":"my_play_key_with_sufficient_length_01","stats_key":"my_stats_key_with_sufficient_length_01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["publish_key"], "my_pub_key_with_sufficient_length_01");
        assert_eq!(json["play_key"], "my_play_key_with_sufficient_length_01");
        assert_eq!(json["stats_key"], "my_stats_key_with_sufficient_length_01");
    }

    #[tokio::test]
    async fn create_stream_rejects_duplicate_custom_keys() {
        let app = router(test_state("a-strong-random-secret-value"));

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"id":"dupkeys","publish_key":"same_key_with_sufficient_length_here","play_key":"same_key_with_sufficient_length_here"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn create_stream_rejects_invalid_custom_key() {
        let app = router(test_state("a-strong-random-secret-value"));

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"badkey","publish_key":"bad/key"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn create_player_accepts_custom_play_key() {
        let state = test_state("a-strong-random-secret-value");
        let app = router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"playerkeys"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams/playerkeys/players")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"name":"Guest","play_key":"guest_play_key_with_sufficient_len01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["play_key"], "guest_play_key_with_sufficient_len01");
    }

    #[tokio::test]
    async fn deleting_a_player_with_another_remaining_inserts_a_revocation_marker() {
        let state = test_state("a-strong-random-secret-value");
        let app = router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"revoketest"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let mut player_ids = Vec::new();
        for name in ["Guest A", "Guest B"] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/streams/revoketest/players")
                        .header("Authorization", "Bearer a-strong-random-secret-value")
                        .header("Content-Type", "application/json")
                        .body(Body::from(format!(r#"{{"name":"{name}"}}"#)))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::CREATED);
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let json: Value = serde_json::from_slice(&body).unwrap();
            player_ids.push(json["id"].as_str().unwrap().to_string());
        }

        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!(
                        "/api/v1/streams/revoketest/players/{}",
                        player_ids[0]
                    ))
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            state.revoked_viewers.lock().contains_key(&player_ids[0]),
            "a successful revocation must leave a marker so live RTMP sessions \
             are kicked"
        );
    }

    #[tokio::test]
    async fn create_and_list_stream_with_valid_token() {
        let state = test_state("a-strong-random-secret-value");
        let app = router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"mystream"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn create_stream_rejects_play_key_that_matches_another_streams_publish_key() {
        let state = test_state("a-strong-random-secret-value");
        let app = router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"id":"victim","publish_key":"pub_victim_key_with_sufficient_length01","play_key":"play_victim_key_with_sufficient_len01","stats_key":"stats_victim_key_with_sufficient_len01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"id":"attacker","publish_key":"pub_attacker_key_with_sufficient_len01","play_key":"pub_victim_key_with_sufficient_length01","stats_key":"stats_attacker_key_with_sufficient_len01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn create_player_rejects_play_key_that_matches_another_streams_publish_key() {
        let state = test_state("a-strong-random-secret-value");
        let app = router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"id":"victim","publish_key":"pub_victim_key_with_sufficient_length01","play_key":"play_victim_key_with_sufficient_len01","stats_key":"stats_victim_key_with_sufficient_len01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"id":"other","publish_key":"pub_other_key_with_sufficient_length01","play_key":"play_other_key_with_sufficient_length01","stats_key":"stats_other_key_with_sufficient_length01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams/other/players")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"name":"Guest","play_key":"pub_victim_key_with_sufficient_length01"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn create_stream_rejects_short_custom_key() {
        let app = router(test_state("a-strong-random-secret-value"));

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header("Authorization", "Bearer a-strong-random-secret-value")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"id":"shortkey","publish_key":"tiny"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn public_stats_nginx_omits_identifiers() {
        use crate::db::Publisher;

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.db.publisher_try_acquire(&Publisher {
            id: "pub_sess".to_string(),
            stream_id: "pubstream".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats-nginx?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let xml = String::from_utf8(body.to_vec()).unwrap();
        assert!(!xml.contains("Secret Name"));
        assert!(xml.contains("<name>stream</name>"));
    }

    #[tokio::test]
    async fn public_stats_nginx_merges_publisher_and_player_into_one_stream() {
        use crate::db::{Player, Publisher};

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.db.publisher_try_acquire(&Publisher {
            id: "pub_sess".to_string(),
            stream_id: "pubstream".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            bitrate_kbps: 2500.0,
            ..Default::default()
        });
        state.db.player_try_acquire(&Player {
            id: "player_sess".to_string(),
            stream_id: "pubstream".to_string(),
            viewer_id: "viewer1".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            bitrate_kbps: 2500.0,
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats-nginx?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let xml = String::from_utf8(body.to_vec()).unwrap();

        // A viewer session must not shadow the publisher's bitrate under the
        // same (redacted) stream name — there must be exactly one <stream>
        // block, carrying the publisher's bw_video, not 0.
        assert_eq!(xml.matches("<stream>").count(), 1);
        assert!(xml.contains("<bw_video>2500000</bw_video>"));
        assert_eq!(xml.matches("<client>").count(), 2);
    }

    #[tokio::test]
    async fn public_stats_nginx_meta_always_has_both_video_and_audio_siblings() {
        use crate::db::Publisher;

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        // Video-only publisher: audio_codec is never set (e.g. no audio
        // track, or the codec hasn't been detected yet).
        state.db.publisher_try_acquire(&Publisher {
            id: "pub_sess".to_string(),
            stream_id: "pubstream".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            bitrate_kbps: 2500.0,
            video_codec: "h264".to_string(),
            video_width: 1920,
            video_height: 1080,
            fps: 60.0,
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats-nginx?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let xml = String::from_utf8(body.to_vec()).unwrap();

        // NOALBS's Nginx provider models <meta> as requiring both <video>
        // and <audio> children — a <meta> with only <video> fails to
        // deserialize there and the whole stream reads as offline. Both
        // must be present, even if <audio/> carries no data.
        assert!(xml.contains("<meta>"));
        assert!(xml.contains("<video>"));
        assert!(xml.contains("<audio/>"));
    }

    #[tokio::test]
    async fn public_stats_nginx_emits_real_metadata_values() {
        use crate::db::Publisher;

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.db.publisher_try_acquire(&Publisher {
            id: "pub_sess".to_string(),
            stream_id: "pubstream".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            bitrate_kbps: 2500.0,
            video_codec: "h264".to_string(),
            audio_codec: "aac".to_string(),
            video_width: 1920,
            video_height: 1080,
            fps: 29.97,
            audio_sample_rate: 48000,
            audio_channels: 2,
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats-nginx?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let xml = String::from_utf8(body.to_vec()).unwrap();

        assert!(xml.contains("<width>1920</width>"));
        assert!(xml.contains("<height>1080</height>"));
        assert!(xml.contains("<frame_rate>30.0</frame_rate>"));
        assert!(xml.contains("<sample_rate>48000</sample_rate>"));
        assert!(xml.contains("<channels>2</channels>"));
        assert!(!xml.contains("<sample_rate>44100</sample_rate>"));
    }

    #[tokio::test]
    async fn public_stats_nginx_missing_audio_metadata_defaults_to_zero() {
        use crate::db::Publisher;

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.db.publisher_try_acquire(&Publisher {
            id: "pub_sess".to_string(),
            stream_id: "pubstream".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            bitrate_kbps: 2500.0,
            video_codec: "h264".to_string(),
            audio_codec: "aac".to_string(),
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats-nginx?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let xml = String::from_utf8(body.to_vec()).unwrap();

        assert!(xml.contains("<sample_rate>0</sample_rate>"));
        assert!(xml.contains("<channels>0</channels>"));
    }

    #[tokio::test]
    async fn public_stats_nginx_player_without_publisher_is_not_marked_active() {
        use crate::db::Player;

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        // A lingering viewer with no active publisher — e.g. the broadcaster
        // dropped but the player connection hasn't been torn down yet.
        state.db.player_try_acquire(&Player {
            id: "player_sess".to_string(),
            stream_id: "pubstream".to_string(),
            viewer_id: "viewer1".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            bitrate_kbps: 2500.0,
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats-nginx?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let xml = String::from_utf8(body.to_vec()).unwrap();

        // Without an active publisher the stream-level <active/> marker must
        // be absent, or nginx-rtmp-compatible consumers (e.g. NOALBS, which
        // treats "active present + bw_video=0" as "keep the previous scene"
        // rather than "offline") never notice the broadcaster is gone.
        assert!(!xml.contains("<active/>"));
        assert!(!xml.contains("<publishing/>"));
    }

    #[tokio::test]
    async fn public_stats_live_json_omits_identifiers() {
        use crate::db::Publisher;

        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pubstream".to_string(),
            name: "Secret Name".to_string(),
            app: "live".to_string(),
            publish_key: "pub_test_key_with_sufficient_length_here".to_string(),
            play_key: "play_test_key_with_sufficient_length_here".to_string(),
            stats_key: "st_test_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.db.publisher_try_acquire(&Publisher {
            id: "pub_sess".to_string(),
            stream_id: "pubstream".to_string(),
            app: "live".to_string(),
            stream_name: "Secret Name".to_string(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        });

        let app = router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats?key=st_test_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("streams").is_none());
        assert!(json.get("players").is_none());
        assert!(json.get("summary").is_none());
        assert!(json.get("id").is_none());
        assert!(json.get("name").is_none());
        assert!(json.get("app").is_none());
        assert!(json.get("uptime").is_some());
    }

    #[tokio::test]
    async fn public_stats_offline_and_errors_are_plain_text() {
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "offstream".to_string(),
            name: "Offline".to_string(),
            app: "live".to_string(),
            publish_key: "pub_off_key_with_sufficient_length_here".to_string(),
            play_key: "play_off_key_with_sufficient_length_here".to_string(),
            stats_key: "st_off_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();

        let app = router(state);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/stats?key=st_off_key_with_sufficient_length_here")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, "Stream offline");

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/stats?key=wrong")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, PUBLIC_STATS_OFFLINE_MSG);

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stats")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, "stats_key required");
    }

    #[tokio::test]
    async fn invalid_bearer_token_denies_protected_routes() {
        let app = router(test_state("correct-token-value-here"));
        let (header, value) = bearer("wrong-token-value-here");
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn api_rate_limit_returns_429_when_exceeded() {
        let state = test_state_with_config(ServerConfig {
            api_token: "token".to_string(),
            http_rate_limit_api: 3,
            ..Default::default()
        });
        let app = router(state);
        let (header, value) = bearer("token");

        for _ in 0..3 {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/streams")
                        .header(header, &value)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn health_rate_limit_does_not_exhaust_authenticated_api_budget() {
        let state = test_state_with_config(ServerConfig {
            api_token: "token".to_string(),
            http_rate_limit_api: 3,
            http_rate_limit_default: 3,
            ..Default::default()
        });
        let app = router(state);
        let (header, value) = bearer("token");

        for _ in 0..3 {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/health")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/streams")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "authenticated admin API must not share the public health rate-limit bucket"
        );
    }

    #[tokio::test]
    async fn stats_rate_limit_returns_429_when_exceeded() {
        let state = test_state_with_config(ServerConfig {
            api_token: "token".to_string(),
            http_rate_limit_stats: 2,
            ..Default::default()
        });
        let stream = Stream {
            id: "ratestream".to_string(),
            name: "Rate".to_string(),
            app: "live".to_string(),
            publish_key: "pub_rate_key_with_sufficient_length_here".to_string(),
            play_key: "play_rate_key_with_sufficient_length_here".to_string(),
            stats_key: "st_rate_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        let app = router(state);
        let uri = "/stats?key=st_rate_key_with_sufficient_length_here";

        for _ in 0..2 {
            let resp = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        let resp = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn oversized_request_body_is_rejected() {
        let state = test_state_with_config(ServerConfig {
            api_token: "a-strong-random-secret-value".to_string(),
            http_max_body_bytes: 1024,
            ..Default::default()
        });
        let app = router(state);
        let huge = "x".repeat(2048);
        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/streams")
                    .header(header, value)
                    .header("Content-Type", "application/json")
                    .body(Body::from(format!(r#"{{"id":"big","name":"{huge}"}}"#)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn delete_stream_without_live_connections_removes_stream() {
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "gone".to_string(),
            name: "Gone".to_string(),
            app: "live".to_string(),
            publish_key: "pub_gone_key_with_sufficient_length_here".to_string(),
            play_key: "play_gone_key_with_sufficient_length_here".to_string(),
            stats_key: "st_gone_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        let app = router(state.clone());
        let (header, value) = bearer("a-strong-random-secret-value");

        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/gone")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "deleted");
        assert!(matches!(state.db.stream_get("gone"), DbLookup::Missing));
        assert!(!state.deleted_streams.lock().contains("gone"));
    }

    #[tokio::test]
    async fn delete_stream_waits_for_a_persisted_publisher_without_conn_state() {
        // An authorization in the worker writes its durable row before the
        // shard installs the in-memory role. A delete in that window must
        // not finalize: otherwise the worker installs a publisher on a
        // stream row that no longer exists.
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pending-auth".to_string(),
            name: "Pending auth".to_string(),
            app: "live".to_string(),
            publish_key: "pub_pending_key_with_sufficient_length".to_string(),
            play_key: "play_pending_key_with_sufficient_length".to_string(),
            stats_key: "st_pending_key_with_sufficient_length".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        let publisher = crate::db::Publisher {
            id: "pub_session_pending_auth".to_string(),
            stream_id: stream.id.clone(),
            app: "live".to_string(),
            stream_name: stream.name.clone(),
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        };
        assert!(state.db.publisher_try_acquire(&publisher));
        assert_eq!(
            state
                .rtmp_bridge
                .durable_session_count_for_stream(&stream.id),
            1
        );

        let app = router(state.clone());
        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/pending-auth")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let DbLookup::Ok(st) = state.db.stream_get("pending-auth") else {
            panic!("stream must wait for the durable publisher row");
        };
        assert!(!st.enabled);
        assert!(state.deleted_streams.lock().contains("pending-auth"));
    }

    #[tokio::test]
    async fn delete_stream_with_live_connections_returns_accepted() {
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "busy".to_string(),
            name: "Busy".to_string(),
            app: "live".to_string(),
            publish_key: "pub_busy_key_with_sufficient_length_here".to_string(),
            play_key: "play_busy_key_with_sufficient_length_here".to_string(),
            stats_key: "st_busy_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.rtmp_bridge.on_connect(1, "127.0.0.1:1000");
        assert!(
            state
                .rtmp_bridge
                .authorize_publish(1, "live", "pub_busy_key_with_sufficient_length_here")
                .is_ok()
        );

        let app = router(state.clone());
        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/busy")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "deleting");
        assert!(state.deleted_streams.lock().contains("busy"));
        assert_eq!(
            state.db.stream_ids_pending_delete(),
            vec!["busy".to_string()]
        );
        let DbLookup::Ok(st) = state.db.stream_get("busy") else {
            panic!("stream should remain until RTMP drain completes");
        };
        assert!(!st.enabled);
    }

    #[tokio::test]
    async fn delete_stream_finalizes_after_rtmp_disconnect() {
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "drain".to_string(),
            name: "Drain".to_string(),
            app: "live".to_string(),
            publish_key: "pub_drain_key_with_sufficient_length_here".to_string(),
            play_key: "play_drain_key_with_sufficient_length_here".to_string(),
            stats_key: "st_drain_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.rtmp_bridge.on_connect(1, "127.0.0.1:1000");
        assert!(
            state
                .rtmp_bridge
                .authorize_publish(1, "live", "pub_drain_key_with_sufficient_length_here")
                .is_ok()
        );

        let app = router(state.clone());
        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/drain")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        state.rtmp_bridge.on_close(1);
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(matches!(state.db.stream_get("drain"), DbLookup::Missing));
        assert!(!state.deleted_streams.lock().contains("drain"));
        assert!(state.db.stream_ids_pending_delete().is_empty());
    }

    #[tokio::test]
    async fn delete_stream_conflict_while_already_deleting() {
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "pending".to_string(),
            name: "Pending".to_string(),
            app: "live".to_string(),
            publish_key: "pub_pend_key_with_sufficient_length_here".to_string(),
            play_key: "play_pend_key_with_sufficient_length_here".to_string(),
            stats_key: "st_pend_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        // A delete started by this node's API owns both marker sets.
        state.deleted_streams.lock().insert("pending".to_string());
        state
            .sticky_deleted_streams
            .lock()
            .insert("pending".to_string());

        let app = router(state.clone());
        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/pending")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        // A cluster-owned marker (force-unpublish/drain) is not a delete in
        // progress: it must not short-circuit the delete.
        let clustered = Stream {
            id: "clustered".to_string(),
            name: "Clustered".to_string(),
            app: "live".to_string(),
            publish_key: "pub_clus_key_with_sufficient_length_here".to_string(),
            play_key: "play_clus_key_with_sufficient_length_here".to_string(),
            stats_key: "st_clus_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&clustered).unwrap();
        state.deleted_streams.lock().insert("clustered".to_string());

        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/clustered")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(matches!(
            state.db.stream_get("clustered"),
            DbLookup::Missing
        ));
    }

    #[tokio::test]
    async fn delete_stream_keeps_eviction_marker_past_warn_interval() {
        let state = test_state("a-strong-random-secret-value");
        let stream = Stream {
            id: "sticky".to_string(),
            name: "Sticky".to_string(),
            app: "live".to_string(),
            publish_key: "pub_sticky_key_with_sufficient_length_here".to_string(),
            play_key: "play_sticky_key_with_sufficient_length_here".to_string(),
            stats_key: "st_sticky_key_with_sufficient_length_here".to_string(),
            enabled: true,
            created_at: now_ts(),
        };
        state.db.stream_add(&stream).unwrap();
        state.rtmp_bridge.on_connect(1, "127.0.0.1:1000");
        assert!(
            state
                .rtmp_bridge
                .authorize_publish(1, "live", "pub_sticky_key_with_sufficient_length_here")
                .is_ok()
        );

        let app = router(state.clone());
        let (header, value) = bearer("a-strong-random-secret-value");
        let resp = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/streams/sticky")
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert!(state.deleted_streams.lock().contains("sticky"));

        tokio::time::sleep(DELETE_DRAIN_WARN_AFTER + Duration::from_millis(50)).await;
        assert!(
            state.deleted_streams.lock().contains("sticky"),
            "deleted_streams must stay set until RTMP sessions drain"
        );

        state.rtmp_bridge.on_close(1);
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(matches!(state.db.stream_get("sticky"), DbLookup::Missing));
        assert!(!state.deleted_streams.lock().contains("sticky"));
    }

    // ---------- handler coverage: shared helpers ----------

    const TOKEN: &str = "a-strong-random-secret-value";

    /// App state with rate limits high enough that a test can make dozens of
    /// requests through one router without tripping 429s.
    fn roomy_state() -> Arc<AppState> {
        test_state_with_config(ServerConfig {
            api_token: TOKEN.to_string(),
            http_rate_limit_api: 10_000,
            http_rate_limit_stats: 10_000,
            http_rate_limit_default: 10_000,
            ..Default::default()
        })
    }

    /// Send one request through the router and return the status and body.
    async fn send(
        app: &Router,
        method: &str,
        uri: &str,
        auth: bool,
        json_body: Option<&str>,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder().method(method).uri(uri);
        if auth {
            builder = builder.header("Authorization", format!("Bearer {TOKEN}"));
        }
        let req = match json_body {
            Some(body) => builder
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
            None => builder.body(Body::empty()).unwrap(),
        };
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    fn error_code(body: &str) -> String {
        let json: Value = serde_json::from_str(body).unwrap();
        json["error"]["code"].as_str().unwrap().to_string()
    }

    fn sample_stream(id: &str) -> Stream {
        Stream {
            id: id.to_string(),
            name: format!("Stream {id}"),
            app: "live".to_string(),
            publish_key: format!("pub_{id}_key_with_sufficient_length_here"),
            play_key: format!("play_{id}_key_with_sufficient_length_here"),
            stats_key: format!("st_{id}_key_with_sufficient_length_here"),
            enabled: true,
            created_at: now_ts(),
        }
    }

    /// Adds `id` to the DB and returns its default viewer id.
    fn add_stream(state: &AppState, id: &str) -> String {
        state.db.stream_add(&sample_stream(id)).unwrap().id
    }

    fn exec_sql(state: &AppState, sql: &str) {
        state.db.with_conn(|c| c.execute_batch(sql)).unwrap();
    }

    /// `(created_at, delete_token)` of an existing stream row.
    fn stream_meta(state: &AppState, id: &str) -> (i64, String) {
        match state.db.stream_get_with_token(id) {
            DbLookup::Ok((stream, token)) => (stream.created_at, token),
            DbLookup::Missing | DbLookup::Failed => panic!("stream missing"),
        }
    }

    /// Makes every `streams` read fail (the SELECT names a column that no
    /// longer exists) so handlers hit their `DbLookup::Failed` branches.
    fn break_stream_reads(state: &AppState) {
        exec_sql(
            state,
            "ALTER TABLE streams RENAME COLUMN name TO name_gone;",
        );
    }

    /// Registers RTMP conn 1 as the live publisher of `id`, so a delete must
    /// take the async (202) drain path.
    fn go_live(state: &AppState, id: &str) {
        state.rtmp_bridge.on_connect(1, "127.0.0.1:1000");
        let key = format!("pub_{id}_key_with_sufficient_length_here");
        assert!(state.rtmp_bridge.authorize_publish(1, "live", &key).is_ok());
    }

    async fn wait_for(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
        let deadline = Instant::now() + timeout;
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // ---------- POST /api/v1/streams ----------

    #[tokio::test]
    async fn create_stream_reports_malformed_json_instead_of_missing_id() {
        let state = roomy_state();
        let app = router(state);
        let (status, body) = send(&app, "POST", "/api/v1/streams", true, Some(r#"{"id":"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            !body.contains("Missing 'id' field"),
            "an extractor rejection must not be reported as a missing id: {body}"
        );
        assert!(body.contains("error"), "{body}");
    }

    #[tokio::test]
    async fn create_player_reports_malformed_json_with_the_api_envelope() {
        let state = roomy_state();
        add_stream(&state, "playermalformed");
        let app = router(state);
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams/playermalformed/players",
            true,
            Some(r#"{"name":"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error_code(&body), "BAD_REQUEST");
        assert!(
            !body.contains("Missing request body"),
            "malformed JSON must not be reported as a missing body: {body}"
        );
    }

    #[test]
    fn xml_escape_drops_xml_forbidden_noncharacters() {
        assert_eq!(xml_escape("a\u{FFFE}b\u{FFFF}c"), "abc");
        assert_eq!(xml_escape("a\u{1}b"), "ab");
        assert_eq!(xml_escape("<&>\""), "&lt;&amp;&gt;&quot;");
    }

    #[tokio::test]
    async fn create_stream_validation_errors() {
        let state = roomy_state();
        let app = router(state.clone());
        let post = |body: Option<&'static str>, auth: bool| {
            let app = app.clone();
            async move { send(&app, "POST", "/api/v1/streams", auth, body).await }
        };

        let (status, body) = post(Some(r#"{"id":"x"}"#), false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(error_code(&body), "UNAUTHORIZED");

        // No JSON body at all and a blank id both mean "missing id".
        let (status, body) = post(None, true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Missing 'id' field"));
        let (status, _) = post(Some(r#"{"id":"   "}"#), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = post(Some(r#"{"id":"ctl","name":"bad\u0001name"}"#), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Name must be"));

        let (status, body) = post(Some(r#"{"id":"k1","play_key":"bad/key"}"#), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("play_key:"));

        let (status, body) = post(Some(r#"{"id":"k2","stats_key":"short"}"#), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("stats_key:"));

        // An id whose previous incarnation is still draining is refused.
        // A delete started by this node's API owns both marker sets.
        state.deleted_streams.lock().insert("draining".to_string());
        state
            .sticky_deleted_streams
            .lock()
            .insert("draining".to_string());
        let (status, body) = post(Some(r#"{"id":"draining"}"#), true).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(body.contains("being deleted"));
        assert!(matches!(state.db.stream_get("draining"), DbLookup::Missing));

        // A cluster-owned marker (force-unpublish/drain) is not a delete in
        // progress: it must not refuse the creation.
        state.deleted_streams.lock().insert("clustered".to_string());
        let (status, body) = post(Some(r#"{"id":"clustered"}"#), true).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    #[tokio::test]
    async fn create_stream_defaults_and_duplicate_id() {
        let state = roomy_state();
        let app = router(state.clone());

        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams",
            true,
            Some(r#"{"id":"dflt"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json["name"], "dflt", "name defaults to the id");
        assert_eq!(json["app"], "live", "app defaults to live");
        assert_eq!(json["players"].as_array().unwrap().len(), 1);
        assert_eq!(json["players"][0]["play_key"], json["play_key"]);

        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams",
            true,
            Some(r#"{"id":"dflt"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error_code(&body), "CONFLICT");
    }

    #[tokio::test]
    async fn create_stream_reports_db_failure() {
        let state = roomy_state();
        exec_sql(
            &state,
            "CREATE TRIGGER no_viewers BEFORE INSERT ON stream_viewers \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let app = router(state.clone());
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams",
            true,
            Some(r#"{"id":"dbfail"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error_code(&body), "INTERNAL_ERROR");
        assert!(
            matches!(state.db.stream_get("dbfail"), DbLookup::Missing),
            "a failed default-viewer insert must roll back the stream row"
        );
    }

    // ---------- DELETE /api/v1/streams/:id ----------

    #[tokio::test]
    async fn delete_stream_rejects_bad_requests() {
        let state = roomy_state();
        add_stream(&state, "keep");
        let app = router(state.clone());

        let (status, _) = send(&app, "DELETE", "/api/v1/streams/keep", false, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/-bad", true, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Invalid stream id"));
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/nope", true, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "NOT_FOUND");
        assert!(matches!(state.db.stream_get("keep"), DbLookup::Ok(_)));

        break_stream_reads(&state);
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/keep", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to load stream"));
        assert!(!state.deleted_streams.lock().contains("keep"));
    }

    #[tokio::test]
    async fn delete_stream_reports_failure_to_disable() {
        let state = roomy_state();
        add_stream(&state, "stuck");
        exec_sql(
            &state,
            "CREATE TRIGGER no_disable BEFORE UPDATE ON streams \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let app = router(state.clone());
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/stuck", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to disable stream"));
        assert!(!state.deleted_streams.lock().contains("stuck"));
        assert!(!state.sticky_deleted_streams.lock().contains("stuck"));
        let DbLookup::Ok(s) = state.db.stream_get("stuck") else {
            panic!("stream must survive a failed disable");
        };
        assert!(s.enabled);
    }

    #[tokio::test]
    async fn failed_begin_delete_keeps_live_sessions_attached() {
        let state = roomy_state();
        add_stream(&state, "livefail");
        go_live(&state, "livefail");
        // Fail only the pending-delete UPDATE (the durable begin). Reads and
        // the session role stay intact, so the handler must not enroll the
        // stream in the RTMP drain.
        exec_sql(
            &state,
            "CREATE TRIGGER no_pending BEFORE UPDATE ON streams \
             WHEN NEW.pending_delete = 1 \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let app = router(state.clone());
        let (status, _) = send(&app, "DELETE", "/api/v1/streams/livefail", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            state.rtmp_bridge.live_conn_count_for_stream("livefail"),
            1,
            "a delete that never reached the durable begin must not disconnect the publisher"
        );
        assert!(!state.deleted_streams.lock().contains("livefail"));
        assert!(!state.sticky_deleted_streams.lock().contains("livefail"));
    }

    #[tokio::test]
    async fn delete_stream_reenables_stream_when_finalize_fails() {
        let state = roomy_state();
        add_stream(&state, "undead");
        exec_sql(
            &state,
            "CREATE TRIGGER no_delete BEFORE DELETE ON streams \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let app = router(state.clone());
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/undead", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to delete stream"));
        let DbLookup::Ok(s) = state.db.stream_get("undead") else {
            panic!("stream must survive a failed finalize");
        };
        assert!(s.enabled, "a failed finalize must roll back the disable");
        assert!(state.db.stream_ids_pending_delete().is_empty());
        assert!(!state.deleted_streams.lock().contains("undead"));
    }

    #[tokio::test]
    async fn failed_delete_does_not_reenable_a_previously_disabled_stream() {
        let state = roomy_state();
        add_stream(&state, "keptoff");
        assert!(state.db.stream_set_enabled("keptoff", false));
        exec_sql(
            &state,
            "CREATE TRIGGER no_delete BEFORE DELETE ON streams \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let app = router(state.clone());
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/keptoff", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to delete stream"));
        let DbLookup::Ok(s) = state.db.stream_get("keptoff") else {
            panic!("stream must survive a failed finalize");
        };
        assert!(
            !s.enabled,
            "rolling back a failed delete must restore the pre-request disabled state"
        );
        assert_eq!(state.db.stream_pending_delete("keptoff"), Some(false));
        assert!(!state.deleted_streams.lock().contains("keptoff"));
    }

    #[tokio::test]
    async fn async_finalize_failure_keeps_the_pending_marker() {
        let state = roomy_state();
        add_stream(&state, "async-pending");
        assert_eq!(state.db.stream_disable("async-pending"), Some(true));
        exec_sql(
            &state,
            "CREATE TRIGGER no_delete BEFORE DELETE ON streams \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );

        assert!(matches!(
            finalize_stream_delete(&state, "async-pending", None).await,
            FinalizeDeleteOutcome::Failed
        ));

        assert!(matches!(
            state.db.stream_get("async-pending"),
            DbLookup::Ok(stream) if !stream.enabled
        ));
        assert_eq!(
            state.db.stream_pending_delete("async-pending"),
            Some(true),
            "the async path must leave the accepted delete recoverable"
        );
    }

    #[cfg(feature = "cluster")]
    #[test]
    fn ambiguous_finalize_does_not_roll_back_or_clear_the_marker() {
        let state = roomy_state();
        add_stream(&state, "amb-finalize");
        assert_eq!(state.db.stream_disable("amb-finalize"), Some(true));
        mark_http_delete_sticky(&state, "amb-finalize");
        let err = CoordError::Cluster(format!(
            "{}raft write: timed out",
            crate::state::AMBIGUOUS_CLUSTER_WRITE_PREFIX
        ));

        let outcome = classify_finalize_delete(&state, "amb-finalize", Some(true), Err(err));

        assert_eq!(outcome, FinalizeDeleteOutcome::Ambiguous);
        assert_eq!(state.db.stream_pending_delete("amb-finalize"), Some(true));
        assert!(state.sticky_deleted_streams.lock().contains("amb-finalize"));
    }

    #[test]
    fn classify_finalize_delete_maps_not_found_and_conflict() {
        let state = roomy_state();
        add_stream(&state, "cls");

        assert_eq!(
            classify_finalize_delete(&state, "cls", None, Err(CoordError::NotFound)),
            FinalizeDeleteOutcome::Deleted
        );
        assert_eq!(
            classify_finalize_delete(&state, "cls", None, Err(CoordError::Conflict)),
            FinalizeDeleteOutcome::Failed
        );
    }

    #[tokio::test]
    async fn background_finalize_failure_keeps_the_stream_recoverable() {
        let state = roomy_state();
        add_stream(&state, "retryfail");
        let (created_at, token) = stream_meta(&state, "retryfail");
        exec_sql(
            &state,
            "CREATE TRIGGER no_delete BEFORE DELETE ON streams \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );

        wait_and_finalize_stream_delete(
            Arc::clone(&state),
            "retryfail".to_string(),
            created_at,
            Some(token),
        )
        .await;

        assert!(matches!(
            state.db.stream_get("retryfail"),
            DbLookup::Ok(stream) if !stream.enabled
        ));
        assert_eq!(state.db.stream_pending_delete("retryfail"), Some(true));
    }

    #[tokio::test]
    async fn ambiguous_delete_answers_202_and_reconciles() {
        let state = roomy_state();
        add_stream(&state, "amb-202");
        let (created_at, token) = stream_meta(&state, "amb-202");

        let response = accept_delete_for_reconcile(&state, "amb-202", created_at, Some(token));

        assert_eq!(response.status(), StatusCode::ACCEPTED);
        wait_for(
            "ambiguous delete to reconcile",
            Duration::from_secs(5),
            || {
                matches!(state.db.stream_get("amb-202"), DbLookup::Missing)
                    && !state.deleted_streams.lock().contains("amb-202")
                    && !state.sticky_deleted_streams.lock().contains("amb-202")
            },
        )
        .await;
    }

    #[tokio::test]
    async fn terminal_fallback_retries_the_identity_fenced_begin() {
        let state = roomy_state();
        add_stream(&state, "once");
        let (created_at, token) = stream_meta(&state, "once");
        // Fail the first pending-delete UPDATE, then let the retry through.
        exec_sql(
            &state,
            "CREATE TABLE fail_once(n INTEGER); \
             INSERT INTO fail_once VALUES(1); \
             CREATE TRIGGER no_first_update BEFORE UPDATE ON streams \
             WHEN (SELECT n FROM fail_once) = 1 \
             BEGIN UPDATE fail_once SET n = 0; SELECT RAISE(FAIL, 'injected'); END;",
        );

        keep_stream_disabled_after_failed_delete(&state, "once", created_at, Some(&token));

        assert!(matches!(
            state.db.stream_get("once"),
            DbLookup::Ok(stream) if !stream.enabled
        ));
        assert_eq!(state.db.stream_pending_delete("once"), Some(true));
    }

    #[tokio::test]
    async fn background_finalize_treats_vanished_row_as_deleted() {
        let state = roomy_state();
        add_stream(&state, "vanish");
        go_live(&state, "vanish");
        let app = router(state.clone());
        let (status, _) = send(&app, "DELETE", "/api/v1/streams/vanish", true, None).await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // Someone else (e.g. startup recovery) removes the row mid-drain.
        assert_eq!(state.db.stream_delete("vanish"), Some(true));
        state.rtmp_bridge.on_close(1);
        wait_for("delete marker to clear", Duration::from_secs(5), || {
            !state.deleted_streams.lock().contains("vanish")
        })
        .await;
        assert!(!state.sticky_deleted_streams.lock().contains("vanish"));
    }

    #[tokio::test]
    async fn failed_delete_terminal_state_keeps_the_stream_disabled_and_pending() {
        let state = roomy_state();
        add_stream(&state, "keepdisabled");
        let (created_at, delete_token) = stream_meta(&state, "keepdisabled");
        assert!(matches!(
            state.db.stream_get("keepdisabled"),
            DbLookup::Ok(stream) if stream.enabled
        ));

        // Simulate the sequence in the terminal arm: the fenced begin marked
        // the row pending, a generic finalize error re-enabled it (clearing the
        // marker), and the terminal arm must restore both properties so a
        // restart can finish the accepted delete.
        assert_eq!(state.db.stream_disable("keepdisabled"), Some(true));
        assert!(state.db.stream_set_enabled("keepdisabled", true));
        assert!(!state.db.stream_pending_delete("keepdisabled").unwrap());

        keep_stream_disabled_after_failed_delete(
            &state,
            "keepdisabled",
            created_at,
            Some(&delete_token),
        );

        assert!(matches!(
            state.db.stream_get("keepdisabled"),
            DbLookup::Ok(stream) if !stream.enabled
        ));
        assert_eq!(
            state.db.stream_pending_delete("keepdisabled"),
            Some(true),
            "the accepted delete must remain recoverable after a terminal failure"
        );
        assert_eq!(
            state.db.stream_ids_pending_delete(),
            vec!["keepdisabled".to_string()]
        );
    }

    #[tokio::test]
    async fn terminal_fallback_disable_keeps_the_pending_marker() {
        let state = roomy_state();
        add_stream(&state, "preserve");
        exec_sql(
            &state,
            "UPDATE streams SET pending_delete=1 WHERE id='preserve'",
        );

        let coord = &state.coordinator;
        coord
            .set_stream_enabled_preserving_pending_delete("preserve", false)
            .unwrap();
        assert!(matches!(state.db.stream_get("preserve"), DbLookup::Ok(s) if !s.enabled));
        // The marker startup recovery keys on must survive the fallback.
        assert_eq!(state.db.stream_pending_delete("preserve"), Some(true));

        // The plain write keeps clearing it for every other caller.
        coord.set_stream_enabled("preserve", false).unwrap();
        assert_eq!(state.db.stream_pending_delete("preserve"), Some(false));
    }

    #[tokio::test]
    async fn failed_delete_terminal_state_does_not_touch_a_replacement() {
        let state = roomy_state();
        add_stream(&state, "replaced");
        let (created_at, delete_token) = stream_meta(&state, "replaced");
        assert_eq!(state.db.stream_delete("replaced"), Some(true));
        add_stream(&state, "replaced");
        let (_, replacement_token) = match state.db.stream_get_with_token("replaced") {
            DbLookup::Ok((stream, token)) => (stream, token),
            DbLookup::Missing | DbLookup::Failed => panic!("replacement missing"),
        };
        assert_ne!(delete_token, replacement_token);

        keep_stream_disabled_after_failed_delete(
            &state,
            "replaced",
            created_at,
            Some(&delete_token),
        );

        assert!(matches!(
            state.db.stream_get("replaced"),
            DbLookup::Ok(stream) if stream.enabled
        ));
        assert_eq!(state.db.stream_pending_delete("replaced"), Some(false));
        assert!(matches!(
            state.db.stream_get_with_token("replaced"),
            DbLookup::Ok((_, token)) if token == replacement_token
        ));
    }

    #[tokio::test]
    async fn failed_delete_terminal_fallback_keeps_the_original_row_state() {
        let state = roomy_state();
        add_stream(&state, "fallback");
        let (created_at, delete_token) = stream_meta(&state, "fallback");
        // Both the fenced begin and the plain disable go through this UPDATE;
        // the terminal fallback must log and leave the row alone when the DB
        // refuses every write instead of panicking or deleting it.
        exec_sql(
            &state,
            "CREATE TRIGGER no_update BEFORE UPDATE ON streams \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );

        keep_stream_disabled_after_failed_delete(
            &state,
            "fallback",
            created_at,
            Some(&delete_token),
        );

        assert!(matches!(
            state.db.stream_get("fallback"),
            DbLookup::Ok(stream) if stream.enabled
        ));
        assert_eq!(state.db.stream_pending_delete("fallback"), Some(false));
    }

    #[tokio::test]
    async fn failed_delete_terminal_ignores_a_row_that_vanished() {
        let state = roomy_state();
        add_stream(&state, "vanished");
        let (created_at, delete_token) = stream_meta(&state, "vanished");
        assert_eq!(state.db.stream_delete("vanished"), Some(true));

        keep_stream_disabled_after_failed_delete(
            &state,
            "vanished",
            created_at,
            Some(&delete_token),
        );

        assert!(matches!(state.db.stream_get("vanished"), DbLookup::Missing));
    }

    #[tokio::test]
    async fn background_finalize_reissues_a_rolled_back_begin() {
        let state = roomy_state();
        add_stream(&state, "revived");
        go_live(&state, "revived");
        let app = router(state.clone());
        let (status, _) = send(&app, "DELETE", "/api/v1/streams/revived", true, None).await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // Simulate a BeginDeleteStream write the leader dropped after the
        // caller-side timeout: the row is enabled again before the drain
        // finishes. The waiter must re-issue the idempotent begin and complete
        // the accepted delete instead of leaving a publishable stream behind.
        assert!(state.db.stream_set_enabled("revived", true));
        state.rtmp_bridge.on_close(1);
        wait_for("delete to finalize", Duration::from_secs(10), || {
            matches!(state.db.stream_get("revived"), DbLookup::Missing)
        })
        .await;
        wait_for("delete marker to clear", Duration::from_secs(5), || {
            !state.deleted_streams.lock().contains("revived")
        })
        .await;
    }

    #[tokio::test]
    async fn background_finalize_abandons_stuck_sessions_after_timeout() {
        let state = roomy_state();
        add_stream(&state, "wedged");
        go_live(&state, "wedged");
        let app = router(state.clone());
        let (status, _) = send(&app, "DELETE", "/api/v1/streams/wedged", true, None).await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // The session never disconnects: the drain gives up after
        // DELETE_DRAIN_TIMEOUT, drops the local roles, and finalizes anyway.
        wait_for(
            "delete to finalize after drain timeout",
            DELETE_DRAIN_TIMEOUT + Duration::from_secs(3),
            || matches!(state.db.stream_get("wedged"), DbLookup::Missing),
        )
        .await;
        assert_eq!(state.rtmp_bridge.live_conn_count_for_stream("wedged"), 0);
        wait_for("delete marker to clear", Duration::from_secs(2), || {
            !state.deleted_streams.lock().contains("wedged")
        })
        .await;
    }

    // ---------- /api/v1/streams/:id/players ----------

    #[tokio::test]
    async fn players_list_endpoint() {
        let state = roomy_state();
        let default_viewer = add_stream(&state, "plist");
        let app = router(state.clone());

        let (status, _) = send(&app, "GET", "/api/v1/streams/plist/players", false, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = send(&app, "GET", "/api/v1/streams/-bad/players", true, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = send(&app, "GET", "/api/v1/streams/nope/players", true, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, body) = send(&app, "GET", "/api/v1/streams/plist/players", true, None).await;
        assert_eq!(status, StatusCode::OK);
        let list: Vec<Value> = serde_json::from_str(&body).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["id"], default_viewer);
        assert_eq!(list[0]["name"], "Player 1");
        assert_eq!(list[0]["enabled"], true);

        break_stream_reads(&state);
        let (status, _) = send(&app, "GET", "/api/v1/streams/plist/players", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn players_list_reports_a_viewer_read_failure_instead_of_an_empty_list() {
        let state = roomy_state();
        add_stream(&state, "plistdb");
        let app = router(state.clone());
        exec_sql(
            &state,
            "ALTER TABLE stream_viewers RENAME COLUMN name TO name_gone;",
        );
        let (status, body) = send(&app, "GET", "/api/v1/streams/plistdb/players", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error_code(&body), "DB_ERROR");
    }

    #[tokio::test]
    async fn player_create_validation_errors() {
        let state = roomy_state();
        add_stream(&state, "pc");
        add_stream(&state, "other");
        let app = router(state.clone());
        let uri = "/api/v1/streams/pc/players";

        let (status, _) = send(&app, "POST", uri, false, Some("{}")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = send(
            &app,
            "POST",
            "/api/v1/streams/-bad/players",
            true,
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = send(
            &app,
            "POST",
            "/api/v1/streams/nope/players",
            true,
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, body) = send(&app, "POST", uri, true, Some(r#"{"name":"a\u0007b"}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Name must be"));
        let (status, body) = send(&app, "POST", uri, true, Some(r#"{"play_key":"bad key"}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("play_key:"));

        // A play key must not collide with this stream's keys, another
        // stream's keys, or an existing viewer's key.
        for taken in [
            "pub_pc_key_with_sufficient_length_here",
            "st_pc_key_with_sufficient_length_here",
            "play_pc_key_with_sufficient_length_here",
            "pub_other_key_with_sufficient_length_here",
        ] {
            let (status, body) = send(
                &app,
                "POST",
                uri,
                true,
                Some(&format!(r#"{{"play_key":"{taken}"}}"#)),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{taken}");
            assert_eq!(error_code(&body), "CONFLICT");
        }
        assert_eq!(state.db.viewer_list("pc").len(), 1);

        // No body: the slot gets a generated key and a numbered name.
        let (status, body) = send(&app, "POST", uri, true, None).await;
        assert_eq!(status, StatusCode::CREATED);
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json["name"], "Player 2");
        assert!(is_valid_access_key(json["play_key"].as_str().unwrap()));
    }

    #[tokio::test]
    async fn player_create_reports_db_failures() {
        let state = roomy_state();
        add_stream(&state, "pcdb");
        exec_sql(
            &state,
            "CREATE TRIGGER no_viewers BEFORE INSERT ON stream_viewers \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let app = router(state.clone());
        let uri = "/api/v1/streams/pcdb/players";
        let (status, body) = send(&app, "POST", uri, true, Some(r#"{"name":"Guest"}"#)).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to create play key"));

        break_stream_reads(&state);
        let (status, body) = send(&app, "POST", uri, true, Some(r#"{"name":"Guest"}"#)).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to load stream"));
    }

    #[tokio::test]
    async fn player_create_reports_duplicate_on_insert_race() {
        // HTTP pre-checks pass, then a BEFORE INSERT trigger claims the same
        // play_key so viewer_add's INSERT hits UNIQUE → CoordError::Duplicate.
        let state = roomy_state();
        add_stream(&state, "pcdup");
        exec_sql(
            &state,
            "CREATE TRIGGER race_play_key BEFORE INSERT ON stream_viewers \
             WHEN NEW.id != 'preempted' \
             BEGIN \
               INSERT INTO stream_viewers (id,stream_id,name,play_key,enabled,created_at) \
               VALUES ('preempted', NEW.stream_id, 'x', NEW.play_key, 1, 0); \
             END;",
        );
        let app = router(state.clone());
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams/pcdup/players",
            true,
            Some(r#"{"name":"Guest","play_key":"race_play_key_with_sufficient_len01"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error_code(&body), "CONFLICT");
        assert!(body.contains("play_key already in use"));
    }

    #[tokio::test]
    async fn player_create_conflicts_while_stream_marker_set() {
        let state = roomy_state();
        add_stream(&state, "pcmark");
        // The delete drain owns this stream: the marker check must reject the
        // request before it ever reads or writes the DB. A delete started by
        // this node's API owns both marker sets.
        state.deleted_streams.lock().insert("pcmark".to_string());
        state
            .sticky_deleted_streams
            .lock()
            .insert("pcmark".to_string());
        let app = router(state.clone());

        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams/pcmark/players",
            true,
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error_code(&body), "CONFLICT");
        assert!(body.contains("Stream is being deleted; try again shortly"));
        assert_eq!(
            state.db.viewer_list("pcmark").len(),
            1,
            "no play key may be added to a stream that is being deleted"
        );

        // A cluster-owned marker (force-unpublish/drain) is not a delete in
        // progress: it must not refuse the play-key creation.
        add_stream(&state, "pccluster");
        state.deleted_streams.lock().insert("pccluster".to_string());
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams/pccluster/players",
            true,
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert_eq!(state.db.viewer_list("pccluster").len(), 2);
    }

    #[tokio::test]
    async fn player_create_conflicts_when_parent_is_pending_delete() {
        let state = roomy_state();
        add_stream(&state, "pcguard");
        // Mark the parent mid-delete directly in the DB, without the in-memory
        // marker, so the request passes the marker check and reaches
        // viewer_add's parent guard.
        assert_eq!(state.db.stream_disable("pcguard"), Some(true));
        assert!(!state.deleted_streams.lock().contains("pcguard"));
        let app = router(state.clone());

        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/streams/pcguard/players",
            true,
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error_code(&body), "CONFLICT");
        assert!(body.contains("Stream is being deleted; try again shortly"));
        assert_eq!(
            state.db.viewer_list("pcguard").len(),
            1,
            "the DB-side guard must stop the viewer insert"
        );
    }

    #[tokio::test]
    async fn player_delete_validation_errors() {
        let state = roomy_state();
        let only_viewer = add_stream(&state, "pd");
        let app = router(state.clone());
        let player_uri = format!("/api/v1/streams/pd/players/{only_viewer}");

        let (status, _) = send(&app, "DELETE", &player_uri, false, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = send(
            &app,
            "DELETE",
            &format!("/api/v1/streams/-bad/players/{only_viewer}"),
            true,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Invalid stream id"));
        let (status, body) = send(&app, "DELETE", "/api/v1/streams/pd/players/x", true, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Invalid player id"));
        let (status, body) = send(
            &app,
            "DELETE",
            &format!("/api/v1/streams/nope/players/{only_viewer}"),
            true,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.contains("Stream not found"));
        let (status, body) = send(
            &app,
            "DELETE",
            "/api/v1/streams/pd/players/vw_does_not_exist_but_is_long_enough",
            true,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.contains("Player not found"));

        let (status, body) = send(&app, "DELETE", &player_uri, true, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Cannot delete the last play key"));
        assert_eq!(state.db.viewer_list("pd").len(), 1);
        assert!(state.revoked_viewers.lock().is_empty());
    }

    #[tokio::test]
    async fn player_delete_refuses_default_play_key() {
        let state = roomy_state();
        let default_viewer = add_stream(&state, "pddefault");
        let app = router(state.clone());
        // A second key makes the "last play key" guard pass, leaving only the
        // default-key invariant to stop the delete.
        let (status, _) = send(
            &app,
            "POST",
            "/api/v1/streams/pddefault/players",
            true,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        let uri = format!("/api/v1/streams/pddefault/players/{default_viewer}");
        let (status, body) = send(&app, "DELETE", &uri, true, None).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error_code(&body), "CONFLICT");
        assert!(body.contains("default play key"));

        // The row survives and the advertised key still authorizes playback.
        let viewers = state.db.viewer_list("pddefault");
        assert_eq!(viewers.len(), 2);
        assert!(viewers.iter().any(|v| v.id == default_viewer));
        let DbLookup::Ok(stream) = state.db.stream_get("pddefault") else {
            panic!("stream must still exist");
        };
        assert!(matches!(
            state.db.viewer_find_by_play_key(&stream.play_key),
            DbLookup::Ok(_)
        ));
        assert!(state.revoked_viewers.lock().is_empty());

        // Deleting a secondary key is still permitted.
        let secondary = viewers
            .iter()
            .find(|v| v.id != default_viewer)
            .expect("secondary viewer")
            .id
            .clone();
        let (status, _) = send(
            &app,
            "DELETE",
            &format!("/api/v1/streams/pddefault/players/{secondary}"),
            true,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(state.db.viewer_list("pddefault").len(), 1);
    }

    #[tokio::test]
    async fn player_delete_reports_db_failures() {
        let state = roomy_state();
        let first = add_stream(&state, "pddb");
        let app = router(state.clone());
        let (status, _) = send(&app, "POST", "/api/v1/streams/pddb/players", true, None).await;
        assert_eq!(status, StatusCode::CREATED);
        // The default viewer shares `streams.play_key` and is refused by the
        // dedicated guard, so drive the DB-error paths through a secondary key.
        let second = state
            .db
            .viewer_list("pddb")
            .into_iter()
            .find(|v| v.id != first)
            .expect("secondary viewer")
            .id;
        let player_uri = format!("/api/v1/streams/pddb/players/{second}");

        // A sibling row with invalid UTF-8 must report a DB error, not "last key".
        exec_sql(
            &state,
            "INSERT INTO stream_viewers (id,stream_id,name,play_key,enabled,created_at) \
             VALUES ('badutf','pddb',CAST(x'80' AS TEXT),'play_bad_utf8_key_1234567890',1,0);",
        );
        let (status, body) = send(&app, "DELETE", &player_uri, true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to load play keys"));
        exec_sql(&state, "DELETE FROM stream_viewers WHERE id='badutf';");

        exec_sql(
            &state,
            "CREATE TRIGGER no_viewer_delete BEFORE DELETE ON stream_viewers \
             BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        );
        let (status, body) = send(&app, "DELETE", &player_uri, true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to delete play key"));
        assert!(!state.revoked_viewers.lock().contains_key(&first));

        exec_sql(
            &state,
            "ALTER TABLE stream_viewers RENAME COLUMN name TO name_gone;",
        );
        let (status, body) = send(&app, "DELETE", &player_uri, true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to load player"));

        break_stream_reads(&state);
        let (status, body) = send(&app, "DELETE", &player_uri, true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to load stream"));
    }

    // ---------- GET /api/v1/streams/:id/stats ----------

    fn add_live_sessions(db: &Db, id: &str, viewer_id: &str) {
        use crate::db::{Player, Publisher};
        assert!(db.publisher_try_acquire(&Publisher {
            id: format!("{id}_pub"),
            stream_id: id.to_string(),
            app: "live".to_string(),
            stream_name: format!("Stream {id}"),
            video_codec: "H264".to_string(),
            audio_codec: "AAC".to_string(),
            video_width: 1280,
            video_height: 720,
            fps: 30.0,
            bitrate_kbps: 3000.0,
            bytes_in: 4096,
            active: true,
            connected_at: now_ts() - 5,
            ..Default::default()
        }));
        assert!(db.player_try_acquire(&Player {
            id: format!("{id}_player"),
            stream_id: id.to_string(),
            viewer_id: viewer_id.to_string(),
            app: "live".to_string(),
            stream_name: format!("Stream {id}"),
            bytes_out: 2048,
            bitrate_kbps: 1500.0,
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));
    }

    #[test]
    fn stats_json_is_byte_identical_to_a_serde_json_value() {
        let state = roomy_state();
        let viewer = add_stream(&state, "sx");
        add_live_sessions(&state.db, "sx", &viewer);
        let (pubs, players) = state.db.stats_sessions(Some("sx"));
        let full = full_stats(&pubs, &players);
        let (p, pl) = (&pubs[0], &players[0]);
        let (uptime, player_uptime) = (full.streams[0].uptime, full.players[0].uptime);
        let video = json!({"codec": "H264", "width": 1280, "height": 720, "fps": 30.0});
        assert_eq!(
            serde_json::to_string(&full).unwrap(),
            json!({
                "streams": [{
                    "id": "sx", "name": p.stream_name, "app": "live", "uptime": uptime,
                    "bytes_in": 4096, "bitrate_kbps": 3000.0, "rtt_ms": 0.0,
                    "video": video, "audio": {"codec": "AAC"},
                }],
                "players": [{
                    "id": "sx_player", "stream_name": pl.stream_name, "app": "live",
                    "uptime": player_uptime, "bytes_out": 2048, "bitrate_kbps": 1500.0,
                    "rtt_ms": 0.0,
                }],
                "summary": {"publishers": 1, "players": 1, "total_clients": 2},
            })
            .to_string()
        );

        let public = public_stats(p);
        assert_eq!(
            serde_json::to_string(&public).unwrap(),
            json!({
                "uptime": public.uptime, "bytes_in": 4096, "bitrate_kbps": 3000.0,
                "rtt_ms": 0.0, "video": video, "audio": {"codec": "AAC"},
            })
            .to_string()
        );
    }

    #[tokio::test]
    async fn public_stats_pace_every_answer_but_live_ones() {
        let state = roomy_state();
        let viewer = add_stream(&state, "sx");
        add_stream(&state, "idle");
        add_live_sessions(&state.db, "sx", &viewer);
        let app = router(state);
        let elapsed = async |uri: String| {
            let start = Instant::now();
            send(&app, "GET", &uri, false, None).await;
            start.elapsed()
        };
        let live_key = "st_sx_key_with_sufficient_length_here";
        let idle_key = "st_idle_key_with_sufficient_length_here";
        let unknown_key = "st_none_key_with_sufficient_length_here";
        for path in ["/stats", "/stats-nginx"] {
            // The answer says itself that the key is valid, so its timing cannot
            // tell more. The fastest of many keeps a busy machine out of it.
            let mut fastest = Duration::MAX;
            for _ in 0..50 {
                fastest = fastest.min(elapsed(format!("{path}?key={live_key}")).await);
            }
            assert!(fastest < STATS_MIN_RESPONSE, "{path} took {fastest:?}");
            for key in [idle_key, unknown_key] {
                assert!(elapsed(format!("{path}?key={key}")).await >= STATS_MIN_RESPONSE);
            }
        }
    }

    #[tokio::test]
    async fn stats_rate_limit_off_admits_every_request() {
        let state = test_state_with_config(ServerConfig {
            api_token: TOKEN.to_string(),
            http_rate_limit_stats: crate::rate_limit::RATE_LIMIT_OFF,
            ..Default::default()
        });
        let viewer = add_stream(&state, "sx");
        add_live_sessions(&state.db, "sx", &viewer);
        let app = router(state);
        for _ in 0..500 {
            let uri = "/stats?key=st_sx_key_with_sufficient_length_here";
            let (status, _) = send(&app, "GET", uri, false, None).await;
            assert_eq!(status, StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn stream_stats_with_bearer_returns_full_json() {
        let state = roomy_state();
        let viewer = add_stream(&state, "sx");
        add_stream(&state, "idle");
        add_live_sessions(&state.db, "sx", &viewer);
        let app = router(state.clone());

        let (status, body) = send(&app, "GET", "/api/v1/streams/sx/stats", true, None).await;
        assert_eq!(status, StatusCode::OK);
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json["summary"]["publishers"], 1);
        assert_eq!(json["summary"]["players"], 1);
        assert_eq!(json["summary"]["total_clients"], 2);
        assert_eq!(json["streams"][0]["id"], "sx");
        assert_eq!(json["streams"][0]["video"]["codec"], "H264");
        assert_eq!(json["streams"][0]["video"]["width"], 1280);
        assert_eq!(json["streams"][0]["audio"]["codec"], "AAC");
        assert!(json["streams"][0]["uptime"].as_i64().unwrap() >= 5);
        assert_eq!(json["players"][0]["id"], "sx_player");
        assert_eq!(json["players"][0]["bytes_out"], 2048);

        let (status, body) = send(&app, "GET", "/api/v1/streams/idle/stats", true, None).await;
        assert_eq!(status, StatusCode::OK);
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json["summary"]["total_clients"], 0);

        let (status, body) = send(&app, "GET", "/api/v1/streams/-bad/stats", true, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Invalid stream id"));
        let (status, body) = send(&app, "GET", "/api/v1/streams/nope/stats", true, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "NOT_FOUND");

        break_stream_reads(&state);
        let (status, body) = send(&app, "GET", "/api/v1/streams/sx/stats", true, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("Failed to load stream"));
    }

    #[tokio::test]
    async fn stream_stats_with_stats_key_returns_public_json_or_offline() {
        let state = roomy_state();
        let viewer = add_stream(&state, "pk");
        add_stream(&state, "pk2");
        let app = router(state.clone());
        let key = "st_pk_key_with_sufficient_length_here";

        // Anything short of the right key for the right stream is
        // indistinguishable from an offline stream.
        for uri in [
            "/api/v1/streams/-bad/stats".to_string(),
            "/api/v1/streams/pk/stats".to_string(),
            "/api/v1/streams/pk/stats?key=wrong".to_string(),
            "/api/v1/streams/pk2/stats?key=st_pk_key_with_sufficient_length_here".to_string(),
            format!("/api/v1/streams/pk/stats?key={key}"),
        ] {
            let (status, body) = send(&app, "GET", &uri, false, None).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
            assert_eq!(body, PUBLIC_STATS_OFFLINE_MSG, "{uri}");
        }

        add_live_sessions(&state.db, "pk", &viewer);
        let (status, body) = send(
            &app,
            "GET",
            &format!("/api/v1/streams/pk/stats?key={key}"),
            false,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json["bitrate_kbps"], 3000.0);
        assert_eq!(json["video"]["height"], 720);
        assert!(json.get("id").is_none() && json.get("players").is_none());
    }

    // ---------- stats-nginx / stat.xsl ----------

    #[tokio::test]
    async fn stat_xsl_serves_stylesheet() {
        let app = router(roomy_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/stat.xsl")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()["Content-Type"], "text/xsl; charset=utf-8");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, STAT_XSL);
    }

    #[tokio::test]
    async fn stats_nginx_missing_and_invalid_keys() {
        let state = roomy_state();
        let viewer = add_stream(&state, "nx");
        add_live_sessions(&state.db, "nx", &viewer);
        let app = router(state);

        let (status, body) = send(&app, "GET", "/stats-nginx", false, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.contains("<error>Missing stats key</error>"));

        // A wrong key gets the same empty document a valid offline key
        // would, never the live stream's data.
        let (status, body) = send(&app, "GET", "/stats-nginx?key=wrong", false, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("<nclients>0</nclients>"));
        assert!(!body.contains("<stream>"));
    }

    #[test]
    fn nginx_xml_unredacted_uses_real_names_for_all_streams() {
        use crate::db::Player;

        let db = Db::open(":memory:").unwrap();
        let viewer = db.stream_add(&sample_stream("a")).unwrap().id;
        let mut other = sample_stream("b");
        other.app = "games".to_string();
        let other_viewer = db.stream_add(&other).unwrap().id;
        assert!(db.player_try_acquire(&Player {
            id: "b_player".to_string(),
            stream_id: "b".to_string(),
            viewer_id: other_viewer,
            app: "games".to_string(),
            stream_name: "b<&>name".to_string(),
            bytes_out: 10,
            active: true,
            connected_at: now_ts(),
            ..Default::default()
        }));

        // Player-only: the application name comes from the player row.
        let (pubs, players) = db.stats_sessions(None);
        let xml = build_nginx_xml(&pubs, &players, false);
        assert!(xml.contains("<name>games</name>"));
        assert!(xml.contains("<name>b&lt;&amp;&gt;name</name>"));
        assert!(xml.contains("<publisher>0</publisher>"));
        assert!(!xml.contains("<publishing/>"));
        assert!(!xml.contains("<meta>"));

        add_live_sessions(&db, "a", &viewer);
        let (pubs, players) = db.stats_sessions(None);
        let xml = build_nginx_xml(&pubs, &players, false);
        assert!(xml.contains("<name>live</name>"), "publisher app wins");
        assert!(xml.contains("<name>Stream a</name>"));
        assert!(xml.contains("<name>b&lt;&amp;&gt;name</name>"));
        assert!(xml.contains("<nclients>3</nclients>"));
        assert_eq!(xml.matches("<stream>").count(), 2);
    }

    #[test]
    fn xml_escape_drops_control_characters() {
        assert_eq!(xml_escape("a\u{1}b\tc\u{1f}"), "ab\tc");
    }

    #[test]
    fn stream_key_part_rejects_empty_and_overlong() {
        assert!(!is_valid_stream_key_part(""));
        assert!(!is_valid_stream_key_part(&"a".repeat(64)));
        assert!(is_valid_stream_key_part(&"a".repeat(63)));
        assert!(!is_valid_stream_key_part("_leading"));
    }

    // ---------- cluster endpoints in standalone mode ----------

    #[tokio::test]
    async fn cluster_endpoints_require_bearer() {
        let app = router(roomy_state());
        for (method, uri) in [
            ("GET", "/api/v1/cluster"),
            ("GET", "/api/v1/cluster/nodes"),
            ("GET", "/api/v1/cluster/streams"),
            ("POST", "/api/v1/cluster/nodes/2/drain"),
            ("POST", "/api/v1/cluster/nodes/2/resume"),
            ("POST", "/api/v1/cluster/nodes/2/promote"),
            ("DELETE", "/api/v1/cluster/nodes/2"),
            ("POST", "/api/v1/cluster/join-proof"),
        ] {
            let (status, body) = send(&app, method, uri, false, None).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
            assert_eq!(error_code(&body), "UNAUTHORIZED");
        }
    }

    #[tokio::test]
    async fn cluster_read_endpoints_describe_standalone_node() {
        let state = roomy_state();
        let viewer = add_stream(&state, "solo");
        add_live_sessions(&state.db, "solo", &viewer);
        add_stream(&state, "quiet");
        let app = router(state);

        let (status, body) = send(&app, "GET", "/api/v1/cluster", true, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap(),
            json!({"enabled": false})
        );

        let (status, body) = send(&app, "GET", "/api/v1/cluster/nodes", true, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), json!([]));

        let (status, body) = send(&app, "GET", "/api/v1/cluster/streams", true, None).await;
        assert_eq!(status, StatusCode::OK);
        let list: Vec<Value> = serde_json::from_str(&body).unwrap();
        assert_eq!(list.len(), 2);
        let solo = list.iter().find(|s| s["stream_id"] == "solo").unwrap();
        assert_eq!(solo["owner_node_id"], Value::Null);
        assert_eq!(solo["epoch"], Value::Null);
        assert_eq!(solo["subscribed_nodes"], json!([]));
        assert_eq!(solo["cluster_players"], 1);
        let quiet = list.iter().find(|s| s["stream_id"] == "quiet").unwrap();
        assert_eq!(quiet["cluster_players"], 0);
    }

    #[tokio::test]
    async fn cluster_node_actions_are_rejected_in_standalone_mode() {
        let app = router(roomy_state());
        for (method, uri) in [
            ("POST", "/api/v1/cluster/nodes/2/drain"),
            ("POST", "/api/v1/cluster/nodes/2/resume"),
            ("POST", "/api/v1/cluster/nodes/2/promote"),
            ("DELETE", "/api/v1/cluster/nodes/2"),
        ] {
            let (status, body) = send(&app, method, uri, true, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri}");
            assert_eq!(error_code(&body), "CLUSTER_DISABLED");
        }
    }

    #[tokio::test]
    async fn cluster_join_proof_validates_request() {
        let app = router(roomy_state());
        let uri = "/api/v1/cluster/join-proof";

        let (status, body) = send(&app, "POST", uri, true, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("Missing request body"));

        let (status, body) = send(
            &app,
            "POST",
            uri,
            true,
            Some(r#"{"node_id":0,"control_addr":"10.0.0.2:7000","media_addr":"10.0.0.2:7001"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("node_id must be a positive integer"));

        let (status, body) = send(
            &app,
            "POST",
            uri,
            true,
            Some(r#"{"node_id":2,"control_addr":"  ","media_addr":"10.0.0.2:7001"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("control_addr and media_addr are required"));

        let (status, body) = send(
            &app,
            "POST",
            uri,
            true,
            Some(r#"{"node_id":2,"control_addr":"10.0.0.2:7000","media_addr":"10.0.0.2:7001"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error_code(&body), "CLUSTER_DISABLED");
    }

    const CORS_STATS_KEY: &str = "st_cors_key_with_sufficient_length_here";

    fn cors_state(live: bool) -> Arc<AppState> {
        use crate::db::Publisher;

        let state = test_state("a-strong-random-secret-value");
        state
            .db
            .stream_add(&Stream {
                id: "corsstream".to_string(),
                name: "Cors".to_string(),
                app: "live".to_string(),
                publish_key: "pub_cors_key_with_sufficient_length_here".to_string(),
                play_key: "play_cors_key_with_sufficient_length_here".to_string(),
                stats_key: CORS_STATS_KEY.to_string(),
                enabled: true,
                created_at: now_ts(),
            })
            .unwrap();
        if live {
            state.db.publisher_try_acquire(&Publisher {
                id: "cors_pub".to_string(),
                stream_id: "corsstream".to_string(),
                app: "live".to_string(),
                stream_name: "Cors".to_string(),
                active: true,
                connected_at: now_ts(),
                ..Default::default()
            });
        }
        state
    }

    async fn cors_request(
        state: Arc<AppState>,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
    ) -> Response {
        let mut req = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            req = req.header(*name, *value);
        }
        router(state)
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    fn allow_origin(resp: &Response) -> Option<&str> {
        resp.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok())
    }

    #[tokio::test]
    async fn public_stats_send_cors_header_live_offline_and_on_errors() {
        let live_key = format!("/stats?key={CORS_STATS_KEY}");
        let resp = cors_request(cors_state(true), Method::GET, &live_key, &[]).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(allow_origin(&resp), Some("*"));
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(serde_json::from_slice::<Value>(&body).is_ok());

        let cases = [
            (live_key.as_str(), StatusCode::OK),
            (
                "/stats?key=st_wrong_key_with_sufficient_length_here",
                StatusCode::OK,
            ),
            ("/stats", StatusCode::UNAUTHORIZED),
            ("/stats-nginx", StatusCode::UNAUTHORIZED),
            ("/stat.xsl", StatusCode::OK),
        ];
        for (uri, status) in cases {
            let resp = cors_request(cors_state(false), Method::GET, uri, &[]).await;
            assert_eq!(resp.status(), status, "{uri}");
            assert_eq!(allow_origin(&resp), Some("*"), "{uri}");
        }

        let nginx = format!("/stats-nginx?key={CORS_STATS_KEY}");
        let resp = cors_request(cors_state(false), Method::GET, &nginx, &[]).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(allow_origin(&resp), Some("*"));
    }

    #[tokio::test]
    async fn public_stats_cors_header_survives_rate_limit() {
        let state = test_state_with_config(ServerConfig {
            api_token: "a-strong-random-secret-value".to_string(),
            http_rate_limit_stats: 0,
            ..Default::default()
        });
        let uri = format!("/stats?key={CORS_STATS_KEY}");
        let resp = cors_request(state, Method::GET, &uri, &[]).await;
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(allow_origin(&resp), Some("*"));
    }

    #[tokio::test]
    async fn public_stats_answer_cors_preflight() {
        let resp = cors_request(
            cors_state(false),
            Method::OPTIONS,
            "/stats",
            &[
                ("Origin", "https://overlay.example"),
                ("Access-Control-Request-Method", "GET"),
            ],
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        assert_eq!(allow_origin(&resp), Some("*"));
        let h = resp.headers();
        assert_eq!(h[header::ACCESS_CONTROL_ALLOW_METHODS], "GET, OPTIONS");
        assert!(!h.contains_key(header::ACCESS_CONTROL_ALLOW_HEADERS));
        assert!(!h.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
    }

    #[tokio::test]
    async fn per_stream_stats_cors_only_for_key_access() {
        let uri = format!("/api/v1/streams/corsstream/stats?key={CORS_STATS_KEY}");
        let resp = cors_request(cors_state(true), Method::GET, &uri, &[]).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(allow_origin(&resp), Some("*"));

        let (name, value) = bearer("a-strong-random-secret-value");
        let resp = cors_request(
            cors_state(true),
            Method::GET,
            "/api/v1/streams/corsstream/stats",
            &[(name, &value)],
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(allow_origin(&resp), None);
    }

    #[tokio::test]
    async fn admin_api_gets_no_cors_headers() {
        let (name, value) = bearer("a-strong-random-secret-value");
        for uri in ["/api/v1/streams", "/api/v1/health", "/api/v1/cluster"] {
            let resp = cors_request(cors_state(false), Method::GET, uri, &[(name, &value)]).await;
            assert_eq!(allow_origin(&resp), None, "{uri}");
            let resp = cors_request(cors_state(false), Method::GET, uri, &[]).await;
            assert_eq!(allow_origin(&resp), None, "{uri}");
        }
        let resp = cors_request(
            cors_state(false),
            Method::OPTIONS,
            "/api/v1/streams",
            &[
                ("Origin", "https://evil.example"),
                ("Access-Control-Request-Method", "POST"),
                ("Access-Control-Request-Headers", "authorization"),
            ],
        )
        .await;
        assert_eq!(allow_origin(&resp), None);
        assert!(
            !resp
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_METHODS)
        );
    }

    /// Every state-changing admin route, as (method, uri).
    const MUTATING_ROUTES: &[(&str, &str)] = &[
        ("POST", "/api/v1/streams"),
        ("DELETE", "/api/v1/streams/1"),
        ("POST", "/api/v1/streams/1/players"),
        ("DELETE", "/api/v1/streams/1/players/1"),
        ("POST", "/api/v1/cluster/nodes/1/drain"),
        ("POST", "/api/v1/cluster/nodes/1/resume"),
        ("POST", "/api/v1/cluster/nodes/1/promote"),
        ("DELETE", "/api/v1/cluster/nodes/1"),
        ("POST", "/api/v1/cluster/join-proof"),
    ];

    #[tokio::test]
    async fn cross_origin_simple_requests_cannot_mutate_without_bearer() {
        // The admin API is Bearer-only (no cookies / ambient credentials), so
        // CSRF tokens do not apply; what must hold is that no request a
        // browser can forge cross-origin -- "simple" content types, no
        // Authorization header -- changes state or is granted CORS access.
        let token = "a-strong-random-secret-value";
        let state = test_state(token);
        let body =
            r#"{"app":"live","name":"csrf","node_id":9,"control_addr":"a:1","media_addr":"b:2"}"#;
        let ambient: &[(&str, &str)] = &[
            ("Cookie", "token=a-strong-random-secret-value; session=1"),
            ("Authorization", "Basic YWRtaW46YWRtaW4="),
            ("Authorization", "bearer a-strong-random-secret-value"),
            ("Authorization", "Bearer"),
            ("Authorization", "Bearer "),
        ];
        for (method, uri) in MUTATING_ROUTES {
            for content_type in [
                "text/plain",
                "application/x-www-form-urlencoded",
                "multipart/form-data; boundary=x",
                "application/json",
            ] {
                for extra in std::iter::once(&("X-None", "")).chain(ambient.iter()) {
                    for target in [uri.to_string(), format!("{uri}?token={token}")] {
                        let mut req = Request::builder()
                            .method(*method)
                            .uri(&target)
                            .header("Origin", "https://evil.example")
                            .header("Content-Type", content_type);
                        if !extra.1.is_empty() {
                            req = req.header(extra.0, extra.1);
                        }
                        let resp = router(Arc::clone(&state))
                            .oneshot(req.body(Body::from(body)).unwrap())
                            .await
                            .unwrap();
                        let status = resp.status();
                        assert!(
                            !status.is_success(),
                            "{method} {target} ({content_type}, {extra:?}) -> {status}"
                        );
                        assert_eq!(
                            allow_origin(&resp),
                            None,
                            "{method} {target} must not be CORS-readable"
                        );
                    }
                }
            }
        }
        assert!(
            state.db.stream_list().is_empty(),
            "forged requests must not create streams"
        );
    }

    #[tokio::test]
    async fn mutating_routes_answer_401_before_parsing_the_body() {
        let state = test_state("a-strong-random-secret-value");
        for (method, uri) in MUTATING_ROUTES {
            for (content_type, body) in [("text/plain", "not json"), ("application/json", "{")] {
                let resp = cors_request_with_body(
                    Arc::clone(&state),
                    Method::from_bytes(method.as_bytes()).unwrap(),
                    uri,
                    &[("Content-Type", content_type)],
                    body,
                )
                .await;
                assert_eq!(
                    resp.status(),
                    StatusCode::UNAUTHORIZED,
                    "{method} {uri} ({content_type}) must not reveal body validation to anonymous callers"
                );
            }
        }
    }

    async fn cors_request_with_body(
        state: Arc<AppState>,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: &'static str,
    ) -> Response {
        let mut req = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            req = req.header(*name, *value);
        }
        router(state)
            .oneshot(req.body(Body::from(body)).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn preflight_to_every_mutating_route_grants_nothing() {
        let state = test_state("a-strong-random-secret-value");
        for (method, uri) in MUTATING_ROUTES {
            let resp = cors_request(
                Arc::clone(&state),
                Method::OPTIONS,
                uri,
                &[
                    ("Origin", "https://evil.example"),
                    ("Access-Control-Request-Method", method),
                    (
                        "Access-Control-Request-Headers",
                        "authorization,content-type",
                    ),
                ],
            )
            .await;
            assert_eq!(allow_origin(&resp), None, "{method} {uri}");
            assert!(
                !resp
                    .headers()
                    .contains_key(header::ACCESS_CONTROL_ALLOW_HEADERS),
                "{method} {uri}"
            );
            assert!(
                !resp
                    .headers()
                    .contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
                "{method} {uri}"
            );
        }
    }

    #[test]
    fn public_stats_request_matching() {
        let none = HeaderMap::new();
        let mut auth = HeaderMap::new();
        auth.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer x"));
        assert!(is_public_stats_request("/stats", &none));
        assert!(is_public_stats_request("/stats", &auth));
        assert!(is_public_stats_request("/api/v1/streams/abc/stats", &none));
        assert!(!is_public_stats_request("/api/v1/streams/abc/stats", &auth));
        assert!(!is_public_stats_request("/api/v1/streams//stats", &none));
        assert!(!is_public_stats_request("/api/v1/streams/a/b/stats", &none));
        assert!(!is_public_stats_request(
            "/api/v1/streams/abc/players",
            &none
        ));
        assert!(!is_public_stats_request("/stats/", &none));
    }
}
