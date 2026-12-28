#![no_main]

//! The `.env` style configuration file, through every reader of it: server,
//! media outputs and cluster settings.

use std::path::PathBuf;
use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use librtmp2_server::cluster::config::ClusterConfig;
use librtmp2_server::config::config_load;
use librtmp2_server::media_output::MediaOutputConfig;

static CONFIG: LazyLock<PathBuf> = LazyLock::new(|| {
    std::env::temp_dir().join(format!("librtmp2-server-fuzz-{}.conf", std::process::id()))
});

fuzz_target!(|data: &[u8]| {
    std::fs::write(&*CONFIG, data).expect("write config");
    let path = CONFIG.to_str().expect("utf-8 path");
    let _ = config_load(path);
    let _ = MediaOutputConfig::load(path);
    let _ = ClusterConfig::load(path);
});
