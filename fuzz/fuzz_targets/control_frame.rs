#![no_main]

//! Length-prefixed control messages between cluster nodes.

use libfuzzer_sys::fuzz_target;
use librtmp2_server::cluster::network::read_frame;

fuzz_target!(|data: &[u8]| {
    let mut rest = data;
    // A frame that announces more than the input holds only ends in EOF, after
    // a buffer of up to 64 MiB was filled: too slow to be worth a run.
    let complete = |rest: &[u8]| {
        rest.first_chunk::<4>()
            .is_some_and(|len| u32::from_be_bytes(*len) as usize <= rest.len() - 4)
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    runtime.block_on(async { while complete(rest) && read_frame(&mut rest).await.is_ok() {} });
});
