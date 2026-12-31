# CONTRIBUTING

This project follows the [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
specification for commit messages. All commits must use English language for messages.

## Code Contribution Guidelines

- **Integration seam stability**: `librtmp2-server` does not implement the RTMP/E-RTMP protocol
  itself — that lives in the separate `librtmp2` crate. Changes to the
  [`RtmpEventHandler`](src/rtmp_bridge.rs) trait are a breaking change for that integration and
  should be coordinated
- **Testing**: All new features must be covered by unit tests alongside the module they touch
  (`#[cfg(test)] mod tests` in the relevant `src/*.rs` file)
- **Security**: Input validation on all HTTP entry points; sanitize all user-provided data before
  database operations
- **Lints**: `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` must pass clean —
  this is enforced in CI

## Build Guidelines

```bash
cargo build           # Debug build
cargo build --release # Release build with optimizations
cargo test             # Run unit tests
cargo fmt              # Format code
cargo clippy --all-targets -- -D warnings  # Lint (same as CI)
```

## Test workflows

| Workflow               | What it checks                                                                         | By hand                                                                                                            |
| ---------------------- | -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Tests                  | Unit and integration tests on x86-64, ARM64 and the minimum Rust version, Docker image | `cargo test --features test-support,cluster`                                                                       |
| Integration tests      | The release binary: smoke, RTMP conformance, packet loss, media outputs, NOALBS        | `scripts/smoke-test.sh`, `conformance-check.sh`, `resilience-test.sh`, `media-outputs-check.sh`, `noalbs-check.sh` |
| Interop matrix, Moblin | Real encoders and players over RTMP and RTMPS                                          | `scripts/interop-cell.sh`                                                                                          |
| Fuzz, Sanitizers       | Parsers in `fuzz/`; unit tests under ASan and TSan                                     | `cargo +nightly fuzz run <target>`                                                                                 |
| Supply chain           | Licenses, advisories and sources (`deny.toml`), SBOM                                   | `cargo deny --all-features check`                                                                                  |
| Lint                   | Workflows, shell scripts, documentation against the source                             | `python3 scripts/docs-check.py`                                                                                    |
| Soak test              | Hours of streaming, started by hand                                                    | `scripts/soak-test.sh`                                                                                             |

The scripts need `ffmpeg`, `jq` and a release build, and describe their options at the top.

## Dependencies

- **Rust** stable toolchain
- **SQLite**: vendored via rusqlite's `bundled` feature — no system SQLite3 needed

## License

Source code is under [Apache 2.0 license](https://www.apache.org/licenses/LICENSE-2.0). Additional
assets have their own license information.
