//! In-process test harness: spins up HTTP + RTMP with an in-memory DB.

use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle as TokioJoinHandle;

use crate::auth_worker;
use crate::config::ServerConfig;
use crate::db::Db;
use crate::http::{self, AppState};
use crate::logger;
use crate::rtmp_bridge::{DbRtmpBridge, RtmpEventHandler};
use crate::server::{
    AUTH_COMPLETIONS_RX, AUTH_WORKER, POLL_INTERVAL_MS, REVOKED_VIEWER_GRACE_MS, RTMP_BRIDGE,
    TrackedConn, clear_rtmp_poll_server, confirm_displaced_publishers_gone,
    live_stream_ids_for_deleted_markers, process_server_connections, rtmp_media_cb,
    rtmp_play_auth_cb, rtmp_publish_auth_cb, set_rtmp_poll_server,
};

static TEST_RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> &'static Runtime {
    TEST_RUNTIME.get_or_init(|| {
        Runtime::new().expect("failed to create tokio runtime for integration tests")
    })
}

pub struct TestServer {
    pub http_base: String,
    pub rtmp_port: u16,
    pub api_token: String,
    pub db: Arc<Db>,
    rtmp_stop: Arc<AtomicBool>,
    rtmp_thread: Option<JoinHandle<()>>,
    http_shutdown: Option<oneshot::Sender<()>>,
    http_task: Option<TokioJoinHandle<()>>,
}

impl TestServer {
    /// Start HTTP + RTMP on loopback using an in-memory database.
    pub fn start(rtmp_port: u16, api_token: &str) -> Self {
        Self::start_with_config(rtmp_port, api_token, ServerConfig::default())
    }

    /// [`Self::start`] from a caller-supplied base config, for callers that
    /// need to override defaults the harness would otherwise impose (the
    /// criterion benchmark issues far more requests per minute than the
    /// production per-peer limits allow). The two fields the harness owns --
    /// the API token and the RTMP bind -- always come from the arguments.
    pub fn start_with_config(rtmp_port: u16, api_token: &str, config: ServerConfig) -> Self {
        logger::init(0, "");

        let db = Arc::new(Db::open(":memory:").unwrap());
        let deleted_streams = Arc::new(Mutex::new(HashSet::new()));
        let sticky_deleted_streams = Arc::new(Mutex::new(HashSet::new()));
        let revoked_viewers = Arc::new(Mutex::new(HashMap::new()));
        let rtmp_bridge = Arc::new(DbRtmpBridge::new(
            Arc::clone(&db),
            Arc::clone(&deleted_streams),
        ));

        let config = ServerConfig {
            api_token: api_token.to_string(),
            rtmp_bind: format!("127.0.0.1:{rtmp_port}"),
            ..config
        };

        let coordinator = Arc::new(crate::state::StateCoordinator::standalone(Arc::clone(&db)));
        rtmp_bridge.set_coordinator(Arc::clone(&coordinator));

        let api_token_lock = Arc::new(parking_lot::RwLock::new(config.api_token.clone()));
        let state = Arc::new(AppState {
            db: Arc::clone(&db),
            config,
            api_token: api_token_lock,
            rtmp_bridge: Arc::clone(&rtmp_bridge),
            coordinator,
            deleted_streams: Arc::clone(&deleted_streams),
            sticky_deleted_streams: Arc::clone(&sticky_deleted_streams),
            revoked_viewers: Arc::clone(&revoked_viewers),
        });

        let app = http::router(state);

        let rt = runtime();
        let http_listener = rt
            .block_on(TcpListener::bind("127.0.0.1:0"))
            .expect("bind HTTP test port");
        let http_addr = http_listener.local_addr().unwrap();
        let http_base = format!("http://{http_addr}");

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let http_task = rt.spawn(async move {
            axum::serve(
                http_listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("HTTP test server failed");
        });

        let rtmp_bind = format!("127.0.0.1:{rtmp_port}");
        let rtmp_stop = Arc::new(AtomicBool::new(false));
        let rtmp_stop_clone = Arc::clone(&rtmp_stop);
        let (rtmp_ready_tx, rtmp_ready_rx) = std::sync::mpsc::channel();
        let deleted_for_rtmp = Arc::clone(&deleted_streams);
        let sticky_for_rtmp = Arc::clone(&sticky_deleted_streams);
        let revoked_for_rtmp = Arc::clone(&revoked_viewers);

        let rtmp_thread = thread::spawn(move || {
            use librtmp2::server::Server as RtmpServer;
            use librtmp2::types::ServerConfig as RtmpConfig;

            let cfg = RtmpConfig {
                max_connections: 32,
                chunk_size: 4096,
                tls_enabled: 0,
                tls_cert_file: std::ptr::null(),
                tls_key_file: std::ptr::null(),
                tls_ca_file: std::ptr::null(),
                tls_insecure: 0,
                // No per-IP cap in tests: multiple simulated clients connect
                // from the same loopback address.
                max_pending_tls_per_addr: i32::MAX,
                max_connections_per_addr: i32::MAX,
            };

            let mut server = match RtmpServer::from_config(cfg, None) {
                Ok(s) => s,
                Err(e) => {
                    let _ = rtmp_ready_tx.send(Err(format!("RTMP init failed: {e}")));
                    return;
                }
            };
            server.defer_media_relay = true;
            server.on_media_cb = Some(rtmp_media_cb);
            server.on_publish_auth_cb = Some(rtmp_publish_auth_cb);
            server.on_play_auth_cb = Some(rtmp_play_auth_cb);

            if let Err(e) = server.listen(&rtmp_bind) {
                let _ = rtmp_ready_tx.send(Err(format!("RTMP bind failed: {e}")));
                return;
            }

            let _ = rtmp_ready_tx.send(Ok(()));
            if let Ok(mut guard) = RTMP_BRIDGE.lock() {
                *guard = Some(Arc::clone(&rtmp_bridge));
            }
            let (auth_worker_handle, auth_completions_rx) =
                auth_worker::spawn(Arc::clone(&rtmp_bridge));
            if let Ok(mut guard) = AUTH_WORKER.lock() {
                *guard = Some(auth_worker_handle);
            }
            if let Ok(mut guard) = AUTH_COMPLETIONS_RX.lock() {
                *guard = Some(auth_completions_rx);
            }

            let mut tracked: HashMap<u64, TrackedConn> = HashMap::new();

            loop {
                if rtmp_stop_clone.load(Ordering::Relaxed) {
                    server.stop();
                    break;
                }

                set_rtmp_poll_server(&mut server);
                let poll_result = server.poll(0);
                clear_rtmp_poll_server();
                if poll_result.is_err() {
                    break;
                }

                let deleted_now: HashSet<String> =
                    deleted_for_rtmp.lock().iter().cloned().collect();
                let revoked_now: HashSet<String> =
                    revoked_for_rtmp.lock().keys().cloned().collect();

                let (current_ids, _just_authorized) = process_server_connections(
                    &mut server,
                    &mut tracked,
                    &rtmp_bridge,
                    &deleted_now,
                    &revoked_now,
                    Duration::from_secs(30),
                );

                let closed_ids: Vec<u64> = tracked
                    .keys()
                    .copied()
                    .filter(|id| !current_ids.contains(id))
                    .collect();
                for conn_id in closed_ids {
                    tracked.remove(&conn_id);
                    rtmp_bridge.on_close(conn_id);
                }

                confirm_displaced_publishers_gone(&server, &rtmp_bridge, 0, 0);

                // Prune transient drain markers once no local session references
                // them; keep HTTP sticky markers until finalize/rollback.
                let live_stream_ids = live_stream_ids_for_deleted_markers(&tracked, &rtmp_bridge);
                let sticky = sticky_for_rtmp.lock();
                deleted_for_rtmp
                    .lock()
                    .retain(|id| live_stream_ids.contains(id) || sticky.contains(id));
                drop(sticky);

                let live_viewer_ids: HashSet<String> = tracked
                    .keys()
                    .copied()
                    .map(|conn_id| rtmp_bridge.viewer_id_for_conn(conn_id))
                    .filter(|viewer_id| !viewer_id.is_empty())
                    .collect();
                revoked_for_rtmp.lock().retain(|viewer_id, inserted_at| {
                    live_viewer_ids.contains(viewer_id)
                        || inserted_at.elapsed()
                            < std::time::Duration::from_millis(REVOKED_VIEWER_GRACE_MS)
                });

                thread::sleep(std::time::Duration::from_millis(POLL_INTERVAL_MS));
            }

            for conn_id in tracked.keys().copied().collect::<Vec<_>>() {
                rtmp_bridge.on_close(conn_id);
            }
        });

        match rtmp_ready_rx.recv_timeout(std::time::Duration::from_secs(5)) {
            Ok(Ok(())) => {}
            Ok(Err(msg)) => panic!("RTMP test server failed: {msg}"),
            Err(_) => panic!("RTMP test server startup timed out"),
        }

        thread::sleep(std::time::Duration::from_millis(100));

        Self {
            http_base,
            rtmp_port,
            api_token: api_token.to_string(),
            db,
            rtmp_stop,
            rtmp_thread: Some(rtmp_thread),
            http_shutdown: Some(shutdown_tx),
            http_task: Some(http_task),
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.rtmp_stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.rtmp_thread.take() {
            let _ = handle.join();
        }
        if let Ok(mut guard) = RTMP_BRIDGE.lock() {
            *guard = None;
        }
        // Dropping the last AuthWorkerHandle closes the worker's request
        // channel, ending its thread's `for req in req_rx` loop on its own.
        if let Ok(mut guard) = AUTH_WORKER.lock() {
            *guard = None;
        }
        if let Ok(mut guard) = AUTH_COMPLETIONS_RX.lock() {
            *guard = None;
        }
        if let Some(tx) = self.http_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.http_task.take() {
            runtime().block_on(async {
                let _ = task.await;
            });
        }
    }
}
