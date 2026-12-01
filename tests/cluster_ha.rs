//! Multi-node HA cluster integration tests (feature = cluster + test-support).

#![cfg(all(feature = "cluster", feature = "test-support"))]

use std::sync::Arc;
use std::time::Duration;

use librtmp2_server::cluster::command::ClusterCommand;
use librtmp2_server::cluster::config::ClusterConfig;
use librtmp2_server::cluster::media::subscription::SubscriptionTable;
use librtmp2_server::cluster::media::timeline::TimelineRemapper;
use librtmp2_server::cluster::membership::check_join_reseed;
use librtmp2_server::cluster::{ClusterManager, SessionHooks};
use librtmp2_server::db::{Db, Stream, StreamViewer};
use librtmp2_server::state::StateCoordinator;
use tempfile::TempDir;

const TEST_API_TOKEN: &str = "cluster-ha-test-api-token";

// Raft acknowledges leader writes before asynchronous learner replication catches up.
// Assert eventual replica state rather than relying on fixed sleeps under CI load.
async fn wait_for_replica_state(description: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"));
}

fn secret() -> String {
    "test-cluster-secret-32-chars-min--".to_string()
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn register_test_session_hooks(mgr: &ClusterManager) {
    mgr.register_session_hooks(SessionHooks {
        deleted_streams: Arc::new(parking_lot::Mutex::new(std::collections::HashSet::new())),
        revoked_viewers: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        api_token: Arc::new(parking_lot::RwLock::new(TEST_API_TOKEN.to_string())),
        force_unpublish_stream: Arc::new(|_: &str| {}),
        retag_stream_epoch: Arc::new(|_: &str, _: u64| true),
        local_stream_sessions: Arc::new(|_: &str| 0u64),
    });
}

fn cluster_cfg(
    node_id: u64,
    bootstrap: bool,
    join: Option<String>,
    join_proof: String,
) -> (ClusterConfig, u16, u16) {
    let control = free_port();
    let media = free_port();
    let mut cfg = ClusterConfig::default();
    cfg.enabled = true;
    cfg.node_id = node_id;
    cfg.bind = format!("127.0.0.1:{control}");
    cfg.media_bind = format!("127.0.0.1:{media}");
    cfg.bootstrap = bootstrap;
    cfg.join = join;
    cfg.join_proof = join_proof;
    cfg.secret = secret();
    cfg.heartbeat = Duration::from_millis(100);
    cfg.advertise_addr = Some(cfg.bind.clone());
    cfg.media_advertise_addr = Some(cfg.media_bind.clone());
    cfg.allow_loopback_peer_addrs = true;
    (cfg, control, media)
}

async fn start_node(
    node_id: u64,
    bootstrap: bool,
    join: Option<String>,
    join_proof: String,
) -> (Arc<ClusterManager>, TempDir) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(format!("n{node_id}.db"));
    let db = Arc::new(Db::open(db_path.to_str().unwrap()).unwrap());
    let (cfg, _, _) = cluster_cfg(node_id, bootstrap, join, join_proof);
    let mgr = ClusterManager::start(cfg, db, tokio::runtime::Handle::current())
        .await
        .expect("start cluster node");
    register_test_session_hooks(&mgr);
    (mgr, dir)
}

async fn start_joiner(
    leader: &ClusterManager,
    node_id: u64,
    join_addr: String,
) -> (Arc<ClusterManager>, TempDir) {
    let (mut cfg, _, _) = cluster_cfg(node_id, false, Some(join_addr), String::new());
    cfg.join_proof = leader
        .mint_join_proof(node_id, &cfg.bind, &cfg.media_bind)
        .expect("mint join proof");
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(format!("n{node_id}.db"));
    let db = Arc::new(Db::open(db_path.to_str().unwrap()).unwrap());
    let mgr = ClusterManager::start(cfg, db, tokio::runtime::Handle::current())
        .await
        .expect("start cluster node");
    register_test_session_hooks(&mgr);
    (mgr, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_style_recovery_relearns_peer_media_addrs() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let join = n1.config.advertise_control();
    let (n2, _d2) = start_joiner(&n1, 2, join).await;
    tokio::time::sleep(Duration::from_millis(800)).await;

    let media2 = n2
        .config
        .media_advertise_addr
        .clone()
        .expect("joiner advertises a media address");
    assert_eq!(
        n1.meta().get(2).map(|(_, media)| media).unwrap_or_default(),
        media2,
        "bootstrap node must know the joiner's media address while both are live"
    );

    // Simulate a plaintext restart: topology is restored from Raft membership
    // with control addresses only, so peer media addresses are missing.
    n1.meta()
        .set_addrs(2, n2.config.advertise_control(), String::new());
    assert!(
        n1.meta()
            .get(2)
            .map(|(_, media)| media)
            .unwrap_or_default()
            .is_empty()
    );

    n1.recover_missing_media_addrs_for_test().await;

    assert_eq!(
        n1.meta().get(2).map(|(_, media)| media).unwrap_or_default(),
        media2,
        "recovery must relearn the peer media address from a topology refresh"
    );
    let _ = n2;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_bootstrap_and_leader() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let join = n1.config.advertise_control();
    let (n2, _d2) = start_joiner(&n1, 2, join.clone()).await;
    let (n3, _d3) = start_joiner(&n1, 3, join).await;
    tokio::time::sleep(Duration::from_millis(800)).await;

    let m1 = n1.metrics().await;
    assert!(m1.is_leader || m1.leader_id.is_some());
    let _ = (n2, n3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_stream_via_follower_forwards_to_leader() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let join = n1.config.advertise_control();
    let (n2, _d2) = start_joiner(&n1, 2, join).await;
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Promote learner so it can participate; writes still forward via OpenRaft.
    let _ = n1.promote_learner(2).await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    let stream = Stream {
        id: "sf".into(),
        name: "SF".into(),
        app: "live".into(),
        publish_key: "pub_wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww".into(),
        play_key: "play_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx".into(),
        stats_key: "stat_yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy".into(),
        enabled: true,
        created_at: 1,
    };
    n2.create_stream(&stream).expect("create via follower");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(matches!(
        n1.db().stream_get("sf"),
        librtmp2_server::db::DbLookup::Ok(_)
    ));
    // Default viewer must exist with identical play_key on both nodes.
    let v1 = n1.db().viewer_list("sf");
    let v2 = n2.db().viewer_list("sf");
    assert_eq!(v1.len(), 1);
    assert_eq!(v1[0].id, v2[0].id);
    assert_eq!(v1[0].play_key, stream.play_key);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_stream_via_leader_replicates() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let join = n1.config.advertise_control();
    let (n2, _d2) = start_joiner(&n1, 2, join).await;
    tokio::time::sleep(Duration::from_millis(600)).await;

    let stream = Stream {
        id: "s1".into(),
        name: "S1".into(),
        app: "live".into(),
        publish_key: "pub_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        play_key: "play_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
        stats_key: "stat_cccccccccccccccccccccccccccccccc".into(),
        enabled: true,
        created_at: 1,
    };
    n1.create_stream(&stream).expect("create");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(matches!(
        n2.db().stream_get("s1"),
        librtmp2_server::db::DbLookup::Ok(_)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn viewer_and_delete_replicate() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let join = n1.config.advertise_control();
    let (n2, _d2) = start_joiner(&n1, 2, join).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let stream = Stream {
        id: "sv".into(),
        name: "SV".into(),
        app: "live".into(),
        publish_key: "pub_dddddddddddddddddddddddddddddddd".into(),
        play_key: "play_eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".into(),
        stats_key: "stat_ffffffffffffffffffffffffffffffff".into(),
        enabled: true,
        created_at: 1,
    };
    n1.create_stream(&stream).unwrap();
    let viewer = StreamViewer {
        id: "v1".into(),
        stream_id: "sv".into(),
        name: "viewer".into(),
        play_key: "play_gggggggggggggggggggggggggggggggg".into(),
        enabled: true,
        created_at: 1,
    };
    n1.create_viewer(&viewer).unwrap();
    wait_for_replica_state("viewer v1 on node 2", || {
        matches!(
            n2.db().viewer_get("sv", "v1"),
            librtmp2_server::db::DbLookup::Ok(_)
        )
    })
    .await;

    n1.begin_delete_stream("sv").unwrap();
    n1.finalize_delete_stream("sv").unwrap();
    wait_for_replica_state("stream sv deletion on node 2", || {
        matches!(
            n2.db().stream_get("sv"),
            librtmp2_server::db::DbLookup::Missing
        )
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ownership_conflict_and_release() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stream = Stream {
        id: "own".into(),
        name: "Own".into(),
        app: "live".into(),
        publish_key: "pub_hhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhh".into(),
        play_key: "play_iiiiiiiiiiiiiiiiiiiiiiiiiiiiiiii".into(),
        stats_key: "stat_jjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjj".into(),
        enabled: true,
        created_at: 1,
    };
    n1.create_stream(&stream).unwrap();
    let ep = n1.acquire_stream_owner("own", 1, 10, 1).expect("acquire");
    // Raft assigns fencing epoch from log index, not the proposed value.
    assert!(ep >= 1);
    let err = n1.acquire_stream_owner("own", 2, 11, 1);
    assert!(err.is_err());
    n1.release_stream_owner("own", ep).unwrap();
    assert!(n1.acquire_stream_owner("own", 2, 12, 1).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ownership_failover_via_release_owners_for_node() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stream = Stream {
        id: "fo".into(),
        name: "FO".into(),
        app: "live".into(),
        publish_key: "pub_kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk".into(),
        play_key: "play_llllllllllllllllllllllllllllllll".into(),
        stats_key: "stat_mmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmm".into(),
        enabled: true,
        created_at: 1,
    };
    n1.create_stream(&stream).unwrap();
    n1.acquire_stream_owner("fo", 99, 1, 1).unwrap();
    n1.release_owners_for_node(99).unwrap();
    assert!(n1.acquire_stream_owner("fo", 1, 2, 1).is_ok());
}

#[test]
fn subscription_dedup() {
    let t = SubscriptionTable::new();
    assert!(t.add(1, "live", "s"));
    assert!(!t.add(1, "live", "s"));
    assert!(!t.remove(1, "live", "s"));
    assert!(t.remove(1, "live", "s"));
}

#[test]
fn timeline_wrap_monotonic() {
    let mut t = TimelineRemapper::new();
    let a = t.map(1, 100);
    let b = t.map(2, 0);
    assert!(b > a);
}

#[test]
fn reseed_refuses_populated_join() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path().join("x.db").to_str().unwrap()).unwrap();
    let s = Stream {
        id: "x".into(),
        name: "x".into(),
        app: "live".into(),
        publish_key: "pub_nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn".into(),
        play_key: "play_oooooooooooooooooooooooooooooooo".into(),
        stats_key: "stat_pppppppppppppppppppppppppppppppp".into(),
        enabled: true,
        created_at: 1,
    };
    db.stream_add(&s).unwrap();
    let err = check_join_reseed(&db, true).unwrap_err();
    assert!(err.contains("reseed") || err.contains("empty") || err.contains("conflict"));
}

#[test]
fn reseed_allows_resume_when_raft_state_present() {
    use librtmp2_server::cluster::membership::JoinReseedAction;
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path().join("resume.db").to_str().unwrap()).unwrap();
    db.with_conn(|conn| {
        conn.execute(
            "INSERT INTO raft_meta(key,val) VALUES('last_applied','{}')",
            [],
        )
        .unwrap();
    });
    let action = check_join_reseed(&db, true).unwrap();
    assert_eq!(action, JoinReseedAction::ResumeExisting);
}

#[tokio::test]
async fn standalone_coordinator_with_cluster_feature() {
    let db = Arc::new(Db::open(":memory:").unwrap());
    let coord = StateCoordinator::standalone(Arc::clone(&db));
    let s = Stream {
        id: "local".into(),
        name: "local".into(),
        app: "live".into(),
        publish_key: "pub_qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq".into(),
        play_key: "play_rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr".into(),
        stats_key: "stat_ssssssssssssssssssssssssssssssss".into(),
        enabled: true,
        created_at: 1,
    };
    coord.create_stream(&s).unwrap();
    assert!(matches!(
        db.stream_get("local"),
        librtmp2_server::db::DbLookup::Ok(_)
    ));
    assert!(coord.cluster_manager().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_write_command_roundtrip() {
    let (n1, _d1) = start_node(1, true, None, String::new()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Exercise SetStreamEnabled via coordinator path after create.
    let stream = Stream {
        id: "en".into(),
        name: "en".into(),
        app: "live".into(),
        publish_key: "pub_tttttttttttttttttttttttttttttttt".into(),
        play_key: "play_uuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuu".into(),
        stats_key: "stat_vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv".into(),
        enabled: true,
        created_at: 1,
    };
    n1.create_stream(&stream).unwrap();
    n1.set_stream_enabled("en", false).unwrap();
    // The delete fallback's preserve variant is a second raft write.
    n1.set_stream_enabled_preserving_pending_delete("en", false)
        .unwrap();
    let lookup = n1.db().stream_get("en");
    match lookup {
        librtmp2_server::db::DbLookup::Ok(s) => assert!(!s.enabled),
        other => panic!("unexpected {other:?}"),
    }
    let _ = ClusterCommand::SetApiToken { token: "x".into() };
}
