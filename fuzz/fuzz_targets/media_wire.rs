#![no_main]

//! Media frames between cluster nodes, in both wire versions (v1 JSON, v2
//! binary). The first byte selects the version, the rest is the byte stream.

use libfuzzer_sys::fuzz_target;
use librtmp2_server::cluster::media::wire::read_frame;

const MAX_FRAME: u32 = 1 << 20;

fuzz_target!(|data: &[u8]| {
    let Some((&selector, mut rest)) = data.split_first() else {
        return;
    };
    let version = 1 + u16::from(selector & 1);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        while read_frame(&mut rest, version, MAX_FRAME, |_| Ok(()), None)
            .await
            .is_ok()
        {}
    });
});
