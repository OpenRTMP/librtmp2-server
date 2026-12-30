//! Runs the real `ServerApp` (the same entry point as the binary) in-process:
//! HTTP API, sharded RTMP poll loops, auth worker, stats flushing, media
//! outputs and shutdown.

use std::io::Write;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use librtmp2::client::Client;
use librtmp2::types::{ErrorCode, Frame, FrameType, VideoCodec};
use librtmp2_server::config::ServerConfig;
use librtmp2_server::rate_limit::RATE_LIMIT_OFF;
use librtmp2_server::server::ServerApp;
use serial_test::serial;
use tokio::sync::oneshot;

const API_TOKEN: &str = "server-run-test-token-0123456789abcdef";
const PUB_KEY: &str = "pub_run_key_with_sufficient_length_here01";
const PLAY_KEY: &str = "play_run_key_with_sufficient_length_here1";
const STATS_KEY: &str = "st_run_key_with_sufficient_length_here001";

static PLAYER_FRAMES: AtomicUsize = AtomicUsize::new(0);

fn on_player_frame(frame: &Frame) {
    if frame.frame_type == FrameType::Video && frame.size >= 16 {
        PLAYER_FRAMES.fetch_add(1, Ordering::SeqCst);
    }
}

struct RunningServer {
    http_base: String,
    rtmp_port: u16,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<Result<(), String>>>,
}

impl RunningServer {
    fn start(dir: &Path, http_port: u16, rtmp_port: u16, config_file: Option<&Path>) -> Self {
        Self::start_with_config(
            dir,
            http_port,
            rtmp_port,
            ServerConfig {
                config_file: config_file
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                ..Default::default()
            },
        )
    }

    /// Starts `ServerApp::run_until` on its own runtime and waits until the
    /// HTTP API answers.
    fn start_with_config(dir: &Path, http_port: u16, rtmp_port: u16, config: ServerConfig) -> Self {
        // SAFETY: the tests in this file are serial and nothing else in this
        // process reads these variables concurrently.
        unsafe {
            std::env::set_var("LRTMP2_DB", dir.join("server.db"));
            std::env::set_var("LRTMP2_API_TOKEN", API_TOKEN);
        }
        let config = ServerConfig {
            http_bind: format!("127.0.0.1:{http_port}"),
            rtmp_bind: format!("127.0.0.1:{rtmp_port}"),
            ..config
        };
        let app = ServerApp::create(config).expect("create server app");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let thread = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("runtime");
            rt.block_on(app.run_until(async {
                let _ = shutdown_rx.await;
            }))
        });

        let http_base = format!("http://127.0.0.1:{http_port}");
        let client = reqwest::blocking::Client::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let up = client
                .get(format!("{http_base}/api/v1/health"))
                .send()
                .is_ok_and(|r| r.status().is_success());
            if up {
                break;
            }
            assert!(Instant::now() < deadline, "server did not come up");
            thread::sleep(Duration::from_millis(20));
        }
        Self {
            http_base,
            rtmp_port,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        }
    }

    fn create_stream(&self, id: &str) {
        self.create_stream_with_keys(id, PUB_KEY, PLAY_KEY, STATS_KEY);
    }

    fn create_stream_with_keys(&self, id: &str, publish: &str, play: &str, stats: &str) {
        let resp = reqwest::blocking::Client::new()
            .post(format!("{}/api/v1/streams", self.http_base))
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .json(&serde_json::json!({
                "id": id,
                "name": "Run Stream",
                "app": "live",
                "publish_key": publish,
                "play_key": play,
                "stats_key": stats,
            }))
            .send()
            .expect("create stream");
        assert_eq!(resp.status(), 201);
    }

    fn delete_stream(&self, id: &str) -> u16 {
        reqwest::blocking::Client::new()
            .delete(format!("{}/api/v1/streams/{id}", self.http_base))
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .send()
            .expect("delete stream")
            .status()
            .as_u16()
    }

    fn stats(&self, id: &str) -> serde_json::Value {
        reqwest::blocking::Client::new()
            .get(format!("{}/api/v1/streams/{id}/stats", self.http_base))
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .send()
            .expect("stats")
            .json()
            .expect("stats json")
    }

    fn stop(mut self) -> Result<(), String> {
        let _ = self.shutdown.take().unwrap().send(());
        self.thread.take().unwrap().join().expect("server thread")
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("lrtmp2-server-run-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn keyframe() -> [u8; 16] {
    [
        0x17, 0x01, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00,
    ]
}

fn send_keyframe(publisher: &mut Client, timestamp: u32) -> Result<(), ErrorCode> {
    let data = keyframe();
    let frame = Frame {
        frame_type: FrameType::Video,
        timestamp,
        size: data.len() as u32,
        data: data.as_ptr(),
        video_codec: VideoCodec::H264,
        video_frame_type: 1,
        ..Default::default()
    };
    publisher.send_frame(&frame)
}

/// Publishes, plays until the player got a frame, and returns the publisher
/// so the caller decides when it disconnects.
fn publish_and_play(rtmp_port: u16) -> Result<Client, ErrorCode> {
    PLAYER_FRAMES.store(0, Ordering::SeqCst);
    let mut publisher = Client::new();
    publisher.connect(&format!("rtmp://127.0.0.1:{rtmp_port}/live/{PUB_KEY}"))?;
    publisher.publish()?;

    let mut player = Client::new();
    player.on_frame_cb = Some(on_player_frame);
    player.connect(&format!("rtmp://127.0.0.1:{rtmp_port}/live/{PLAY_KEY}"))?;
    player.play()?;

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut ts = 0;
    while PLAYER_FRAMES.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        send_keyframe(&mut publisher, ts)?;
        ts += 40;
        player.poll(50)?;
    }
    Ok(publisher)
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
#[serial]
fn run_serves_http_and_relays_rtmp_until_shutdown() {
    let dir = temp_dir("relay");
    let server = RunningServer::start(&dir, 19781, 19782, None);
    server.create_stream("run-stream");

    let rtmp_port = server.rtmp_port;
    let publisher = thread::spawn(move || publish_and_play(rtmp_port))
        .join()
        .unwrap()
        .expect("publish/play through ServerApp::run");
    assert!(
        PLAYER_FRAMES.load(Ordering::SeqCst) > 0,
        "player should receive a relayed frame"
    );
    wait_for("stream to show as live", || {
        server.stats("run-stream")["summary"]["publishers"] == 1
    });

    // Deleting a live stream drains its RTMP sessions before the row goes.
    let status = server.delete_stream("run-stream");
    assert!(status == 200 || status == 202, "delete status {status}");
    drop(publisher);
    wait_for("stream to be deleted", || {
        reqwest::blocking::Client::new()
            .get(format!("{}/api/v1/streams", server.http_base))
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .send()
            .and_then(|r| r.json::<Vec<serde_json::Value>>())
            .is_ok_and(|list| !list.iter().any(|s| s["id"] == "run-stream"))
    });

    server.stop().expect("run_until returns Ok after shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[serial]
fn run_with_media_outputs_records_and_runs_hooks() {
    let dir = temp_dir("media");
    let recordings = dir.join("recordings");
    let hook_log = dir.join("hooks.log");
    let config_file = dir.join("server.env");
    std::fs::write(
        &config_file,
        format!(
            "MEDIA_RECORDING_ENABLED=true\n\
             MEDIA_RECORDING_PATH={}\n\
             MEDIA_EXEC_PUBLISH=echo \"publish $OPENRTMP_STREAM_ID\" >> {log}\n\
             MEDIA_EXEC_PUBLISH_DONE=echo \"done $OPENRTMP_STREAM_ID\" >> {log}\n",
            recordings.display(),
            log = hook_log.display(),
        ),
    )
    .unwrap();

    let server = RunningServer::start(&dir, 19783, 19784, Some(&config_file));
    server.create_stream("rec-stream");

    let rtmp_port = server.rtmp_port;
    let publisher = thread::spawn(move || publish_and_play(rtmp_port))
        .join()
        .unwrap()
        .expect("publish/play with media outputs");
    drop(publisher);

    wait_for("publish-done hook", || {
        std::fs::read_to_string(&hook_log).is_ok_and(|log| log.contains("done"))
    });
    server.stop().expect("run_until returns Ok after shutdown");

    let log = std::fs::read_to_string(&hook_log).unwrap();
    assert!(log.contains("publish"), "publish hook ran: {log:?}");

    let flv = walk_files(&recordings)
        .into_iter()
        .find(|p| p.extension().is_some_and(|e| e == "flv"))
        .expect("a recording file");
    let bytes = std::fs::read(&flv).unwrap();
    assert!(
        bytes.starts_with(b"FLV"),
        "recording starts with an FLV header"
    );
    assert!(bytes.len() > 13, "recording holds at least one tag");
    let _ = std::fs::remove_dir_all(&dir);
}

fn walk_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out
}

#[test]
#[serial]
fn run_with_shards_relays_across_shards() {
    // SAFETY: serial test; see `RunningServer::start`.
    unsafe { std::env::set_var("LRTMP2_RTMP_SHARDS", "4") };
    let dir = temp_dir("shards");
    let server = RunningServer::start(&dir, 19785, 19786, None);
    server.create_stream("shard-stream");

    let rtmp_port = server.rtmp_port;
    let result = thread::spawn(move || -> Result<usize, ErrorCode> {
        PLAYER_FRAMES.store(0, Ordering::SeqCst);
        let mut publisher = Client::new();
        publisher.connect(&format!("rtmp://127.0.0.1:{rtmp_port}/live/{PUB_KEY}"))?;
        publisher.publish()?;

        // SO_REUSEPORT spreads connections over the shards, so with several
        // players at least one usually lands on another shard than the
        // publisher and is fed through the cross-shard relay.
        let mut players = Vec::new();
        for _ in 0..4 {
            let mut player = Client::new();
            player.on_frame_cb = Some(on_player_frame);
            player.connect(&format!("rtmp://127.0.0.1:{rtmp_port}/live/{PLAY_KEY}"))?;
            player.play()?;
            players.push(player);
        }

        let deadline = Instant::now() + Duration::from_secs(8);
        let mut ts = 0;
        while PLAYER_FRAMES.load(Ordering::SeqCst) < 8 && Instant::now() < deadline {
            send_keyframe(&mut publisher, ts)?;
            ts += 40;
            for player in &mut players {
                player.poll(10)?;
            }
        }
        Ok(PLAYER_FRAMES.load(Ordering::SeqCst))
    })
    .join()
    .unwrap();
    unsafe { std::env::remove_var("LRTMP2_RTMP_SHARDS") };

    let frames = result.expect("publish/play across shards");
    assert!(frames > 0, "players should receive relayed frames");
    server.stop().expect("run_until returns Ok after shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A reconnecting encoder replaces its old connection, which the server
/// still considers alive, on the first attempt, and a connected viewer keeps
/// receiving media.
fn publisher_takeover(shards: &str, rtmp_port: u16, http_port: u16) {
    // SAFETY: serial test; see `RunningServer::start`.
    unsafe { std::env::set_var("LRTMP2_RTMP_SHARDS", shards) };
    let dir = temp_dir(&format!("takeover-{shards}"));
    let server = RunningServer::start(&dir, rtmp_port, http_port, None);
    server.create_stream("takeover");
    let rtmp_port = server.rtmp_port;
    let result = thread::spawn(move || -> Result<(), ErrorCode> {
        let url = format!("rtmp://127.0.0.1:{rtmp_port}/live/{PUB_KEY}");
        let mut publisher = Client::new();
        publisher.connect(&url)?;
        publisher.publish()?;
        send_keyframe(&mut publisher, 0)?;
        let mut player = Client::new();
        player.on_frame_cb = Some(on_player_frame);
        player.connect(&format!("rtmp://127.0.0.1:{rtmp_port}/live/{PLAY_KEY}"))?;
        player.play()?;

        // More rounds than the auth-failure limit allows failures.
        let mut replaced = Vec::new();
        for round in 0..12 {
            let mut next = Client::new();
            next.connect(&url)?;
            next.publish()?;
            replaced.push(std::mem::replace(&mut publisher, next));
            PLAYER_FRAMES.store(0, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut ts = 0;
            while PLAYER_FRAMES.load(Ordering::SeqCst) < 2 {
                assert!(
                    Instant::now() < deadline,
                    "no media for the viewer after takeover {round}"
                );
                send_keyframe(&mut publisher, ts)?;
                ts += 40;
                player.poll(10)?;
            }
        }
        Ok(())
    })
    .join();
    unsafe { std::env::remove_var("LRTMP2_RTMP_SHARDS") };
    result.unwrap().expect("every takeover succeeds");
    server.stop().expect("run_until returns Ok after shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[serial]
fn publisher_takeover_on_one_shard() {
    publisher_takeover("1", 19795, 19796);
}

#[test]
#[serial]
fn publisher_takeover_across_shards() {
    publisher_takeover("4", 19797, 19798);
}

struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Publishes to `id` over `url` with two steady viewers and one that keeps
/// reconnecting, until `stop`. Returns the number of frames sent.
fn stream_until(stop: &AtomicBool, url: &str, id: &str) -> Result<usize, ErrorCode> {
    let connect = |key: String| {
        let mut client = Client::new();
        client.set_tls_client_config(None, true);
        client.connect(&format!("{url}/live/{key}"))?;
        Ok::<_, ErrorCode>(client)
    };
    let mut publisher = connect(format!("pub_{id}_key_with_sufficient_length_here"))?;
    publisher.publish()?;
    let play_key = format!("play_{id}_key_with_sufficient_length_here");
    let mut viewers = Vec::new();
    for _ in 0..2 {
        let mut viewer = connect(play_key.clone())?;
        viewer.on_frame_cb = Some(on_player_frame);
        viewer.play()?;
        viewers.push(viewer);
    }
    let mut timestamp = 0;
    while !stop.load(Ordering::SeqCst) {
        let mut visitor = connect(play_key.clone())?;
        visitor.play()?;
        for _ in 0..10 {
            send_keyframe(&mut publisher, timestamp)?;
            timestamp += 40;
            for viewer in &mut viewers {
                viewer.poll(2)?;
            }
        }
    }
    Ok(timestamp as usize / 40)
}

/// Polls all three statistics formats of `id` until `stop` and checks that
/// every answer is complete and that the byte counter never runs backwards.
fn poll_stats_until(stop: &AtomicBool, server: &RunningServer, id: &str) -> usize {
    let client = reqwest::blocking::Client::new();
    let key = format!("st_{id}_key_with_sufficient_length_here");
    let get = |path: String| {
        let resp = client
            .get(format!("{}{path}", server.http_base))
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .send()
            .expect("stats answer");
        assert_eq!(resp.status(), 200);
        resp.text().expect("stats body")
    };
    let mut rounds = 0;
    let mut last_bytes = 0;
    while !stop.load(Ordering::SeqCst) {
        for path in [
            format!("/api/v1/streams/{id}/stats"),
            format!("/stats?key={key}"),
        ] {
            let json: serde_json::Value = serde_json::from_str(&get(path)).expect("stats json");
            let publisher = json["streams"].get(0).unwrap_or(&json);
            if let Some(summary) = json.get("summary") {
                let players = json["players"].as_array().unwrap().len();
                assert_eq!(summary["publishers"], 1);
                assert_eq!(summary["players"], players);
                assert_eq!(summary["total_clients"], players + 1);
            }
            let bytes = publisher["bytes_in"].as_u64().expect("bytes_in");
            assert!(
                bytes >= last_bytes,
                "bytes_in fell from {last_bytes} to {bytes}"
            );
            last_bytes = bytes;
        }
        let xml = get(format!("/stats-nginx?key={key}"));
        assert!(
            xml.contains("<publishing/>") && xml.ends_with("</rtmp>\n"),
            "{xml}"
        );
        rounds += 1;
    }
    rounds
}

#[test]
#[serial]
fn stats_stay_correct_while_streams_and_clients_come_and_go() {
    let dir = temp_dir("stats");
    let certs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cluster-tls");
    let cert = |name: &str| certs.join(name).to_string_lossy().into_owned();
    let config = ServerConfig {
        tls_enabled: true,
        tls_cert_file: cert("node1.pem"),
        tls_key_file: cert("node1.key"),
        rtmps_bind: "127.0.0.1:19789".to_string(),
        http_rate_limit_stats: RATE_LIMIT_OFF,
        http_rate_limit_api: 1_000_000,
        ..Default::default()
    };
    let server = RunningServer::start_with_config(&dir, 19787, 19788, config);
    let add = |id: &str| {
        let key = |kind: &str| format!("{kind}_{id}_key_with_sufficient_length_here");
        server.create_stream_with_keys(id, &key("pub"), &key("play"), &key("st"));
    };
    let streams = [
        ("plain", "rtmp://127.0.0.1:19788"),
        ("secure", "rtmps://127.0.0.1:19789"),
    ];
    for (id, _) in streams {
        add(id);
    }
    PLAYER_FRAMES.store(0, Ordering::SeqCst);

    let stop = AtomicBool::new(false);
    let stop_polling = AtomicBool::new(false);
    let live = |id: &str| {
        let stats = server.stats(id);
        stats["streams"][0]["bitrate_kbps"].as_f64() > Some(0.0)
    };
    thread::scope(|scope| {
        // The scope waits for its threads, also when a check below fails.
        let _stop_on_failure = (StopOnDrop(&stop), StopOnDrop(&stop_polling));
        let publishers = streams.map(|(id, url)| {
            let stop = &stop;
            scope.spawn(move || stream_until(stop, url, id))
        });
        for (id, _) in streams {
            wait_for("a measured bitrate", || live(id));
        }

        let pollers: Vec<_> = (0..8)
            .map(|n| {
                let (stop, server) = (&stop_polling, &server);
                scope.spawn(move || poll_stats_until(stop, server, streams[n % 2].0))
            })
            .collect();
        // Clients that never finish their request, and ones that leave without
        // reading the answer; and streams that are added and removed.
        let mut unfinished = Vec::new();
        for n in 0..15 {
            let address = server.http_base.trim_start_matches("http://");
            let mut slow = TcpStream::connect(address).unwrap();
            slow.write_all(b"GET /stats?key=").unwrap();
            unfinished.push(slow);
            let mut aborted = TcpStream::connect(address).unwrap();
            let key = "st_plain_key_with_sufficient_length_here";
            write!(
                aborted,
                "GET /stats-nginx?key={key} HTTP/1.1\r\nHost: x\r\n\r\n"
            )
            .unwrap();
            drop(aborted);
            let id = format!("extra{n}");
            add(&id);
            assert_eq!(server.stats(&id)["summary"]["total_clients"], 0);
            assert_eq!(server.delete_stream(&id), 200);
        }
        stop_polling.store(true, Ordering::SeqCst);
        for poller in pollers {
            assert!(poller.join().unwrap() > 0, "every client got answers");
        }
        stop.store(true, Ordering::SeqCst);
        for publisher in publishers {
            let sent = publisher
                .join()
                .unwrap()
                .expect("no RTMP client was dropped");
            assert!(sent > 0);
        }
    });
    assert!(
        PLAYER_FRAMES.load(Ordering::SeqCst) > 0,
        "viewers got frames"
    );

    for (id, _) in streams {
        wait_for("the sessions to end", || {
            server.stats(id)["summary"]["total_clients"] == 0
        });
    }
    server.stop().expect("run_until returns Ok after shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}
