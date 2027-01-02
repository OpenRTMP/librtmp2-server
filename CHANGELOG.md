# Changelog

All notable changes to this project will be documented in this file.

> ⚠️ **Alpha software.** `librtmp2-server` is in active early development. It has **no fixed, stable
> release version yet** — everything below is pre-release (alpha) and configuration, APIs, and
> behavior may change at any time without notice. Pin to a specific git commit if you depend on it.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/). While in alpha the
project stays on `0.x`; semantic-versioning guarantees only begin at `1.0.0`.

## [Unreleased]

### Changed

- CI only: benchmark runs also build the previous release and measure it alternately with the new
  version on the same machine. Release notes and `BENCHMARKS.md` compare versions with these values
  and no longer with a run on a different CPU.

## [0.11.0] — 2026-12-31

### Added

- `LOG_IP` shortens IP addresses in the log to `100.100.100.0` or `100.100.0.0`. `PRIVACY_MODE=true`
  turns the shorter form on.
- `HTTP_MAX_CONNECTIONS` (default 1024) limits concurrent HTTP connections.

### Changed

- HTTP connections that send no complete request, or stop reading a response, are closed after 30
  seconds.
- The log file is created readable for its owner and group only. An existing file keeps its
  permissions.
- Dependency bump: `librtmp2` 0.17.7 -> 0.17.8. That release counts completed payloads towards the
  reassembly limit for as long as `chunk_read` holds them.
- Release version `0.10.0` → `0.11.0`.
- Dependency updates: `bitflags` 2.13.4, `syn` 3.0.14, `thiserror` 2.0.28, `uuid` 1.30.1 and
  `wasm-bindgen` 0.2.132 (`js-sys`/`web-sys` 0.3.109).
- CI only: the "Update Cargo.lock" workflow runs on request only and leaves version updates to
  Renovate; build jobs run without a stored GitHub token; "Tests" collects the individual test
  workflows and has a new one with clusters of 5 and 10 servers. Markdown files are formatted
  automatically, `taiki-e/install-action` is 2.91.11, and the fuzz and sanitizer workflows use the
  Rust nightly of 2026-12-28.

### Fixed

- The first media of a publisher is no longer lost when it arrives right after
  `NetStream.Publish.Start`. Without its codec headers, viewers got no picture until the encoder
  sent them again.
- Cluster without TLS: a node learns the addresses of members that joined after it. Before, it sent
  them no heartbeats and could not deliver their streams, and with five or more nodes the last one
  could count itself as cut off until the others were restarted.
- Cluster: a publisher on a node that is not the leader is no longer disconnected right after its
  start.
- HTTP rate limits behind a trusted proxy use the last `X-Forwarded-For` field when a request
  carries several.
- HLS output of a deleted stream is no longer served after a stream with the same name is created.

## [0.10.0] — 2026-12-30

### Changed

- A publish with a valid `publish_key` now takes the stream over from the connection that currently
  publishes it, and the server closes that connection. An encoder that loses its network is live
  again on its first reconnect; before, it was refused for about 15 seconds until the server noticed
  that the old connection was dead. In a cluster, this applies to a reconnect to the node that holds
  the old connection.
- Release version `0.9.2` → `0.10.0`.
- Dependency updates: `openssl-src` 400.1.1 (OpenSSL 4.1.1), `reqwest` 0.13.6, `hyper-util` 0.1.23,
  `tower-http` 0.7.1, `serde_json` 1.0.158, `bitflags` 2.13.3 and `data-encoding` 2.12.0.
- CI only: `softprops/action-gh-release` 3.1.1, `taiki-e/install-action` 2.91.9 and 2.91.10, the
  fuzz and sanitizer workflows use a pinned nightly Rust that Renovate updates, and the benchmark
  documentation is refreshed from the latest CI runs.

### Fixed

- A refused publish with a valid key whose stream is in use no longer counts towards the
  authentication failure limit. An encoder that retried once per second could lock itself out for
  about a minute.

### Tests

- The cluster network tests that share the authentication failure tracker run one after another
  (#467).
- ThreadSanitizer no longer reports the documented false positive in SQLite's WAL index (#462).
- The Moblin check stops with a clear message when the simulator settings are missing, and removes
  its working directory at the end (#463).

## [0.9.2] — 2026-12-28

### Changed

- Dependency bump: `librtmp2` 0.17.6 -> 0.17.7, so the server and its release binaries use the
  current protocol library release. 0.17.7 contains dependency and CI updates only, no public API
  change.
- Release version `0.9.1` → `0.9.2`.

## [0.9.1] — 2026-12-28

### Added

- More automated tests: the release binary under smoke, RTMP conformance, packet loss, media output
  and NOALBS checks, fuzzing, sanitizers, ARM64, the minimum Rust version, dependency checks with an
  SBOM, AV1 and mixed RTMP/RTMPS interop, Moblin on an iOS simulator and a soak test. See the table
  in `CONTRIBUTING.md`.

### Changed

- The unmaintained crates `chrono` and `rustls-pemfile` are replaced by `jiff` 1.1.1 (log
  timestamps) and the PEM reader of `rustls-pki-types` (cluster certificates).
- Release version `0.9.0` → `0.9.1`.
- Dependency updates: `proc-macro2` 1.0.113, `syn` 3.0.11, `tokio` 1.55.1 and the matching lockfile
  maintenance bumps.
- CI only: `taiki-e/install-action` 2.91.7 and 2.91.8, and the benchmark documentation refreshed
  from the latest CI runs.

### Fixed

- Cluster: `CLUSTER_NODE_NAME` and `CLUSTER_NODE_TIMEOUT_MS` were accepted but ignored. The name now
  appears in the API and the panel, also for the other nodes. The timeout sets how long a silent
  peer still counts as alive; a value below 1000 ms or below three heartbeat intervals is refused at
  startup. Set or change the timeout only when every node runs this release, see
  `docs/clustering.md`.
- Logger timestamps use `jiff::ZonedDateTime` after `jiff` 1.x renamed `Zoned`, restoring the build
  after the dependency update.
- The README describes `GET /api/v1/health` and the stream list as they are: the ports need the API
  token, and the list includes the stream keys.

## [0.9.0] — 2026-12-25

### Added

- `HTTP_RATE_LIMIT_STATS=off` (`LRTMP2_HTTP_RATE_LIMIT_STATS=off`) removes the request limit of the
  public statistics endpoints, for dashboards and monitoring that poll often.
- `scripts/stats_bench.py` and the _Stats benchmarks_ workflow compare the statistics endpoints and
  the streaming load of two builds, see `docs/ci-benchmarks.md`.

### Changed

- Dependency bump: `librtmp2` 0.17.5 -> 0.17.6. That release clamps `Buffer::set_size` to the read
  cursor, so it can no longer move the write cursor below the read cursor after a drain and make
  `peek` or the available slice run backwards and panic, and corrects the chunk documentation. There
  is no public signature or API change, so no server code changes.
- Statistics requests read from their own read-only SQLite connections. They no longer wait for each
  other, for publish/play authorization or for the periodic statistics write, and no longer hold
  those up.
- Public statistics of a live stream are answered at once. The fixed 50 ms answer time stays for
  unknown keys and offline streams, where it hides whether a key exists.
- Statistics queries use an index over the live sessions of one stream, are prepared once per
  connection, and are written to JSON and XML without intermediate objects. The output is unchanged.
- The cost of an HTTP rate-limit check no longer grows with the configured limit.
- The default limit of the public statistics endpoints is 300 requests per minute and client instead
  of 30. NOALBS asks once per second, ran into the old limit and switched a healthy stream to the
  offline scene. An existing configuration file that sets `HTTP_RATE_LIMIT_STATS=30` keeps that
  value.
- Dependency updates: `cc` 1.16.0, `proc-macro2` 1.0.108, `thiserror` 2.0.24, `uuid` 1.30.0,
  `wasm-bindgen` 0.2.131 (`wasm-bindgen-futures` 0.4.81), `js-sys` and `web-sys` 0.3.108, and the
  matching lockfile maintenance bumps.
- CI only: GitHub Actions pins updated (`softprops/action-gh-release` 3.1.0,
  `taiki-e/install-action` 2.91.6), Renovate config inlined to be self-contained, and the benchmark
  documentation refreshed from the latest CI runs.

### Fixed

- Cluster: an ownership sync or hydrate no longer replaces a newer local owner or epoch with a stale
  database snapshot when the map generation advanced in between. The health loop and refresh paths
  capture the generation before reading rows (#449).
- A rejected cluster `Unsubscribe` is remembered and retried under the subscribe lock until the peer
  queue has room. A new `Subscribe` waits for the pending `Unsubscribe` and is queued right after
  it, so the owner refcount stays balanced; pending state is cleared on reconnect, disconnect and
  shutdown (#449).
- Benchmarks: the sweep configures SRS in the syntax SRS 6 accepts. SRS exited at startup before,
  which also dropped LiveForge from the results and blocked re-measuring a published release. A
  re-measurement now uses the sweep script of the workflow's commit instead of the one in the tag.
- Benchmarks: a re-measurement replaces published results only when every server has results, and an
  incomplete or partly published one now fails visibly instead of ending green.
- Release workflow: publishing the GitHub Release for an existing tag no longer fails with a 403
  when workflow files changed on `main` after the tag was created. That failure also skipped the
  Docker image and the benchmarks.

## [0.8.3] — 2026-12-22

### Fixed

- Cluster TLS builds its rustls configs with an explicit AWS-LC crypto provider instead of the
  process-wide default, so a process that installed a different provider (or none) can no longer
  fail while setting up the cluster listener or client. The Docker build installs `cmake` for
  AWS-LC's native build, and the tests use the same provider as production.
- SQLite extended error codes are read from rusqlite 0.44's `NonZero<i32>`, so UNIQUE and PRIMARY
  KEY collisions still take the duplicate-viewer path while every other constraint failure stays a
  database error.

### Changed

- Dependency bump: `librtmp2` 0.17.4 -> 0.17.5. That release addresses RUSTSEC-2026-0649 and
  RUSTSEC-2026-0650 in `serde_json` and updates transitive dependencies; there is no public
  signature or API change, so no server code changes.
- Dependency updates: `rusqlite` 0.44 (bundled SQLite via `libsqlite3-sys` 0.41), `rustls` 0.23.49
  (`aws-lc-rs` 1.20.0), `tokio` 1.54.2, `tracing` 0.1.45, `serde` 1.0.230, `serde_json` 1.0.157,
  `hyper` 1.13.1, `hyper-util` 0.1.22, `hyper-rustls` 0.27.11, `rand` 0.10.5, `chrono` 0.4.46, `mio`
  1.2.6, `socket2` 0.6.7, `cc` 1.15.0 and the matching lockfile maintenance bumps.
- The Docker base image moves to Alpine 3.25 (#416).
- CI only: GitHub Actions pins updated, and Renovate/Dependabot now use the shared OpenRTMP policy
  preset (#413).

### Tests

- An RTMP/RTMPS client interoperability matrix.
- The cluster tests that share the global read budgets are serialized (#420).

### Documentation

- Benchmark data documented and crates.io metadata added (#414).

## [0.8.2] — 2026-12-01

### Changed

- Dependency bump: `librtmp2` 0.17.3 -> 0.17.4. That release fixes receive-path behaviour the server
  relies on: an aggregate is charged once against the per-recv message budget and an unprocessed
  tail is kept instead of failing the connection, and the staging cap follows a raised
  `max_msg_length`. No public signature change, so no server code changes.

### Fixed

- A DELETE that fails before the durable begin no longer disconnects live publishers/players; the
  stream is enrolled in the RTMP drain only after the begin commits or its outcome is ambiguous.
- An ambiguous `FinalizeDeleteStream` is no longer reported as a definite 500 and no longer rolls
  back a row that may already be gone; the synchronous path answers 202 and reconciles in the
  background.
- The terminal delete fallback retries the identity-fenced begin; only if that fails does it disable
  the row, and that last write now leaves `pending_delete` untouched so a restart can still finish
  the accepted delete. A replacement stream is never marked pending.

## [0.8.1] — 2026-11-23

### Changed

- Dependency bump: `librtmp2` 0.17.2 -> 0.17.3. That release is documentation and CI only, with no
  public signature, ABI or runtime behaviour change, so nothing in this server behaves differently;
  the bump picks up the completed rustdoc (every public item documented, every example runnable) and
  the corrected documentation of the `librtmp2` contracts this server relies on:
  - `Conn::handle_command` ignores an AMF0 payload whose command name cannot be read, so a peer
    sending an extension command cannot break an ingested session.
  - `Conn::inject_relay_frame` requires an app name and a resolvable relay route key, and
    `Conn::relay_route_key` prefers a pinned `relay_key` over the app/stream fallback.
  - `session::stream::publish_begin`/`play_begin` only set the role flag; the stream name comes from
    the `session::publish`/`session::play` wrappers.
  - The E-RTMP wire details the relay and init-cache code depends on: multitrack descriptors are two
    AMF0 values, `fourCcList` is a UI32 count plus UI16-length entries, and `capsEx` is two UI32
    masks with an implied version.
- The minimum supported `librtmp2` is now 0.17.3, so the documented contracts above are guaranteed
  rather than assumed.

## [0.8.0] — 2026-11-21

### Security

- A cluster snapshot seek is bounded to the bytes already received for every `SeekFrom` variant. A
  small authenticated frame with a far chunk offset made the snapshot writer reserve that many bytes
  and abort the process; a legitimate retry may still rewind.
- Bearer tokens are compared with the full length difference. `ct_str_eq` truncated the length XOR
  to a byte, so a token 256 bytes longer could compare equal to a shorter NUL-filled candidate.

### Fixed

- An ambiguous cluster `CreateStream` that was dispatched but not confirmed returns 503 with
  `CLUSTER_WRITE_UNKNOWN` (or `CLUSTER_TIMEOUT` for an actual timeout) instead of a definite 500.
  The stream and its generated keys may have committed; the message asks for the same stream ID and
  any supplied keys before assuming success.
- A forwarded cluster write now shares one deadline across its connect, auth, send and response
  phases. The local Raft attempt is bounded separately, so a connect/auth expiry is undispatched and
  cannot be mistaken for a dispatched write by an outer timer. A pre-send timeout still returns 503
  `CLUSTER_TIMEOUT` with a safe-to-retry message; the local Raft attempt and the post-send phases
  stay ambiguous.
- `mask_api_token` masks by characters instead of byte slicing, so a stored non-ASCII token no
  longer panics startup.
- A release or player retirement that races a queued `PersistPlay` settles the fast-play viewer slot
  exactly once: a row inserted after the release is retired, a failed post-insert deactivation is
  queued for retry, and the active player counts are rebuilt after a batch panic rollback and after
  a cascade stream delete.
- Resync publishes player counts under the same active-before-pending lock order as the reserve
  path, so a concurrent reserve/cancel cannot lose an increment and the inverted order can no longer
  deadlock.
- IPv6 rate-limit buckets are keyed by /64, so addresses in one /64 share a bucket. A host
  controlling a /48 can still use many /64 buckets and may evict other clients' buckets once the
  tracking cap is reached. A panicking `Db::batch` transaction is rolled back instead of leaving
  `BEGIN IMMEDIATE` open, a `player_update` read error fails closed without reserving a slot, and a
  player-list read fault answers 500 instead of a false last-key 400.
- A dual-role connection whose publisher row vanished (cluster heal or delete drain) is closed
  instead of having its media re-attributed to the stream it plays. Phantom publisher and player
  roles are cleared with their in-memory slots, and relay state is dropped before such a kick.

### Changed

- Package version `0.7.0` → `0.8.0`. `SnapshotBuf` is public, so this is a minor bump under the
  crate's pre-1.0 rules.
- Built on librtmp2 0.17.2.
- The CI benchmark sweep compares against MediaMTX v1.21.4 (was v1.21.3).
- Dependency updates: rusqlite 0.43 (bundled SQLite), OpenRaft 0.10.1 (`openraft` and
  `openraft-legacy`) and clap 4.6.9.

## [0.7.0] — 2026-11-12

### Added

- Docker Hub images. Every release and channel build now also publishes
  `docker.io/openrtmp/librtmp2-server` next to GHCR and Quay, using the org-level `DOCKERHUB_*`
  secrets. `README.dockerhub.md` is the paste-ready repository description.

### Security

- A cluster delete keeps its per-row random `delete_token` through `SeedFromStandalone`; a seed
  entry written before tokens existed derives the same deterministic fallback on every replica. A
  stream seeded on a fresh learner can be deleted through that node again, and log-replayed and
  snapshot-restored nodes no longer diverge.
- Cluster startup upgrades the shared SQLite connection to `synchronous=FULL` before any Raft state
  is read or written, so a granted vote or acknowledged log entry survives a power loss. An
  in-memory database is rejected for durable Raft commits; standalone keeps `NORMAL` for join
  latency.
- A stream drain counts durable active session rows, and a disabled or pending-delete stream refuses
  new publisher and player rows, so an authorization that finishes after finalize cannot install a
  ghost role. Ownership release takes the per-connection entry under one lock and only for the
  stream being released, and delete markers are published under a consistent sticky-then-deleted
  lock order.

### Fixed

- A publish or play authorization that is still in flight no longer lets the old tracked role
  deactivate the row it just installed; the old role is released only after the pending
  authorization resolves, for publishers and players alike.
- A cluster delete whose forwarded write fails after dispatch is treated as ambiguous and finalized
  in the background, while a connect, TLS or auth failure that never reached the leader stays a
  definite 500. A failed DELETE restores the stream's pre-request enabled state instead of always
  enabling it.
- The players list uses the checked viewer reader, so a viewer-table failure returns the DB error
  envelope instead of `200 []`.
- The sticky-marker lock is released before viewer lookups and the idle sleep, so a poll pass cannot
  hold it across an unrelated viewer lookup.

### Changed

- Package version `0.6.9` → `0.7.0`.
- The HA control plane is built on OpenRaft 0.10 through the v1 RPC and snapshot adapter. Raft
  voters must still run the same build before relying on the delete/ownership fences; see
  `docs/clustering.md`.
- Built on librtmp2 0.17.1.
- The Docker runtime image tracks the `alpine:3.24` tag, which provides the riscv64 variant, instead
  of pinning `3.24.4`.
- The multi-arch Docker workflow accepts a `ref` input so a release image can be rebuilt from the
  exact tag.
- Dependency updates: rusqlite 0.42 (bundled SQLite) and uuid 1.29.2.
- CI workflows pin third-party GitHub Actions to commit SHAs.

## [0.6.9] — 2026-11-06

### Security

- Unauthenticated RTMP connections may hold at most half of `RTMP_MAX_CONNECTIONS` (at least one
  pre-auth slot); established publish/play sessions keep the rest. The reservation is process-wide
  across poll shards, applies to single-shard, TLS and plaintext shard shapes, and evicts the oldest
  idle sockets first; a connection with an authorization in flight is not counted as an idle
  squatter. A concurrent connect burst trims a proportional share per shard instead of the full
  excess in every shard, so new clients can still authenticate.

### Fixed

- A retried begin-delete is fenced on the row's `created_at` and a per-row random `delete_token`,
  and every replica stores the same token, so a replacement that reuses the stream id within the
  same second cannot be disabled by the retry. Snapshots preserve the token map, pre-token rows
  derive a deterministic identity, and the delete handler reads `created_at` and the token in one
  query, retrying a failed read. A later DELETE can restart after a terminal failure.
- The background finalizer re-issues the identity-fenced begin-delete before every finalize attempt,
  so a write the leader dropped after the caller-side timeout cannot leave an accepted delete
  half-applied. After a terminal failure it keeps `pending_delete=1` for startup recovery. The async
  202 path no longer re-enables the row when finalize fails; only the synchronous 500 path rolls the
  disable back.
- A node-ownership release adds one repair pass bounded by the release's own apply index, so rows
  that were committed but not yet applied on the caller's node no longer survive the release. A
  release or cleanup is fenced by epoch and log index, and a failed ownership read neither queues an
  unfenced cleanup nor retries a release whose hydration failed.
- Cluster play refs are tracked per player session and per standby replica. Epoch-only changes keep
  the existing refs, a same-stream replay unsubscribes and re-subscribes the session, and a
  resubscribe tick no longer leaks a ref.
- The health loop no longer awaits the bandwidth probe. Overlapping probes are guarded, the
  PowerShell call is bounded by a deadline and takes its command by mutable reference so the server
  builds on Windows, the sampling interval is measured from real samples, and the adapter name is
  escaped.
- A cluster bind on port 0 is rejected, a port-only bind is normalized before it is advertised, and
  a valid advertised address spelling is preserved for join proofs.
- A rolled-back auth group closes its connection through the normal poll path, roles revoked by the
  protocol layer are released in the same poll pass, the ownership tracker survives a failed
  database read, and forwarded Raft writes are bounded by the local write timeout.
- Forwarded membership changes run in a detached task; the caller's wait stays bounded and a
  timed-out transition is not cancelled.
- Malformed JSON request bodies return the API error envelope.

### Changed

- Built on librtmp2 0.17.0.
- Raft voters must run the same build before the delete and ownership fences are relied on: an older
  voter ignores the new serde-defaulted fence fields and falls back to the previous behavior.
- The benchmark sweep compares against the stable SRS release v6.0-r3.
- The Docker runtime image uses Alpine 3.24.4.
- Dependency updates: cc 1.11.1, mime 0.3.18, smallvec 1.16.5, toml_edit 0.25.19, winnow 1.0.5.

## [0.6.8] — 2026-11-01

### Fixed

- A publisher that keeps sending media is no longer dropped for not answering RTMP pings (librtmp2
  0.16.1). The DJI Osmo Pocket 3 never sends a ping response and was disconnected after about 15
  seconds of streaming.
- The release benchmark run measures the compared servers again. On the Ubuntu 26.04 runners their
  binary paths no longer reached the sweep, so the v0.6.7 release record only contains
  librtmp2-server.
- The GitHub release body keeps the generated pull request list and compare link below the CHANGELOG
  section.
- After a cluster node recovers from isolation, it reacquires ownership of its streams at a fresh
  epoch and re-stamps its local publishers, so their exported frames are no longer fenced by
  receivers. A claim whose publisher closed in the meantime is released again.
- A local admission refusal no longer forces a local publisher off; only a real ownership conflict
  does.
- A superseded join proof is spent right away, and a failed ownership or publisher read no longer
  triggers destructive cleanup.
- The streams API reports a storage failure instead of returning an empty list, keeps the status of
  rejected requests, and answers a cluster write timeout with a retryable error.
- Stats output drops code points that are not valid in XML, and older databases get the `rtt_ms`
  columns migrated.
- Failed session inserts are logged, rapid stream switches are debounced, and the media-output path
  no longer looks up the database for every frame.
- IPv6 pre-auth slots are keyed by /64, the cluster control read limit matches what the writer
  sends, and an invalid per-IP cap override keeps the configured cap.
- The benchmark sweep does not publish incomplete join legs or legs with zero frames per viewer,
  retries its final rebase, and rejects a warmup that covers the whole run.

### Changed

- Built on librtmp2 0.16.1. Besides the ping fix above, a peer that keeps sending but stops reading
  what the server sends is now closed after 10 seconds without any of its queued output going out.
- Dependency update: openssl 0.10.82 (openssl-sys 0.9.118).

## [0.6.7] — 2026-11-01

### Security

- Recording files are created with `create_new`, so a recording never opens or overwrites an
  existing path, including a planted file or symlink. A file whose permissions cannot be restricted
  is removed again. Publisher metadata reaches the `MEDIA_EXEC_PUBLISH`/`MEDIA_EXEC_PUBLISH_DONE`
  hooks only as environment variables, never as part of the shell command; a regression test covers
  this.

### Added

- librtmp2's own log lines (handshake, `connect`, per-connection close reasons, error replies) go to
  the server log, prefixed `librtmp2:`, and follow `LOG_LEVEL`/`LOG_FILE`. Before, the library wrote
  straight to stderr and its debug lines could never be turned on.
- The startup line names the server and librtmp2 versions and the log level.
- A connection that closes without publishing or playing logs how long it lived, so a client that
  reconnects and drops within a second is easy to spot.

### Fixed

- A stream-ownership write that failed for any reason (not only a client-side deadline) is now
  reconciled as ambiguous, so a forwarded write that failed after the leader already committed no
  longer leaves a ghost owner row that blocks the stream on every node until a restart.
- A one-time join proof is now spent only once the joining node has been seen alive, so a lost join
  response no longer strands a statically configured join proof for the whole replay window.
- The pending ambiguous-acquire list keeps a record while the write's outcome is still unknown, so a
  write that lands after the client-side give-up is always reconciled and released instead of
  leaving a ghost owner.
- The heartbeat round-trip budget now scales with the configured heartbeat interval instead of a
  fixed 500 ms cap, so a healthy peer on a slower link is no longer marked DOWN; heartbeat failures
  and timeouts are logged instead of being discarded.
- A cluster drain marker no longer short-circuits the HTTP delete, stream creation or play-key
  creation: only a delete started by this node's own API counts as "a delete is in progress".
- When the init cache cannot be queued for a peer, the subscribe registration is no longer abandoned
  silently; the registration is kept and the init cache is re-sent at the next resync point, so the
  peer stays subscribed and the missing codec headers are repaired.
- A failed publisher/player deactivation on connection close is now retried from the poll loop, so
  the row no longer keeps a publisher or viewer slot reserved until the next server start.
- The re-initialisation marker is kept on the connection that did not receive the init cache, so
  that connection still restarts with the codec headers.
- An explicitly configured cluster capacity of zero is no longer reset by the absolute-capacity
  alternative, so a drain-only node stays drain-only.
- The command line accepts the conventional `--help` long flag.
- A refused API-token rotation is now reported instead of being reported as a success.
- An empty database-path environment variable now falls through to the documented fallback variable.
- The TLS switches accept the common boolean spellings (`yes`/`no`/`on`/`off`, case-insensitive).
- The benchmark sweep exits non-zero when a load leg failed, so an incomplete sweep can no longer
  replace the published benchmark record; the sweep merge rejects an incomplete result before
  writing it; the measurement window is validated against the run window; the docker helper scripts
  resolve the source tree from the environment instead of a hard-coded path; and the cluster HA
  helper refreshes the copied source tree completely.

### Changed

- Built on librtmp2 0.16.0: every closed RTMP connection logs its close reason, and the library
  answers the digest handshake that DJI cameras and other Flash-style encoders send, completes the
  connect `_result`, accepts a SetChunkSize above 65536 and a fmt=1 header on a new chunk stream,
  and logs peer-supplied connect fields escaped.
- `BENCHMARKS.md` and the CI sweep compare against MediaMTX v1.21.3, nginx 1.31.8 with
  nginx-rtmp-module master, SRS 8.0 (`v8.0-d2`) and LiveForge main @ a93fa22.
- Dependency updates: rusqlite 0.41 (bundled SQLite via libsqlite3-sys 0.39), parking_lot 0.13,
  tokio 1.54.1, aws-lc-rs 1.19, uuid 1.29.
- CI: GitHub Actions are pinned to full commit SHAs, the Cargo.lock update workflow passes the
  branch name through an environment variable instead of interpolating it into the shell, and the
  Docker release jobs get only the Quay credentials they need.

## [0.6.6] — 2026-10-21

### Security

- Hardened RTMP publish/play authentication throttling so a saturated failure tracker can no longer
  refuse clients it has never seen fail; only a source's own failed attempts spend its budget, and
  IPv6 sources share one bucket per `/64` so a single host cannot mint one bucket per address.
- Hardened cluster authentication throttling so a saturated failure tracker cannot deny legitimate
  control-plane peers; an unseen source is now throttled only after its own failure budget is
  exhausted, and IPv6 sources share one bucket per routed `/64`.
- Hardened the cluster media read budget and v2 control-frame validation so a single peer cannot
  monopolize shared read capacity.
- A plaintext cluster no longer trusts a peer's advertised `DOWN`/`ISOLATED` health as liveness:
  `DOWN` is derived locally from heartbeat timeliness and quorum state from the local voter view, so
  a forged heartbeat can no longer arm an ownership release or fake quorum loss. Advertised
  admission states, load and session counts are still accepted as hints.
- The control plane's pre-auth connection budget now reserves capacity for configured member/peer
  source addresses, so an unauthenticated flood of half-open connections can only exhaust the
  non-member budget instead of starving heartbeats/Raft traffic and fencing live nodes.
- Repeated `publish` commands on one RTMP connection no longer force a full media-output rebuild per
  command. Rapid generation bumps are coalesced within a short per-connection window; a genuine
  republish after that window still starts a new recording/HLS/push/exec session.

### Fixed

- An async stream delete no longer polls every peer every 50 ms: remote session counts are queried
  at a slower cadence and peers that are DOWN or have missed the liveness window are neither dialed
  nor counted from their last heartbeat cache, so a dead peer can no longer pin the drain for the
  full timeout.
- A same-id rejoin that lands inside the leader's DOWN-to-ownership-release grace now still releases
  the previous incarnation's `stream_owners` rows instead of cancelling the queued release and
  stranding ghost owners.
- Cluster media subscriptions now track inbound fan-out refs and outbound (local viewer) refs
  separately, with the wire state of each outbound subscription held per connection. An ownership
  handoff no longer leaves a viewer subscribed with no `Subscribe` on the wire, and releasing an
  outbound ref no longer disturbs the peer's inbound subscription.
- A fresh-connection replay of cluster media subscriptions now retries control sends rejected by
  queue backpressure (bounded) instead of silently truncating the replay while keeping the refs.
- A transient control-plane failure while authorizing an inbound cluster media subscription is now
  reported as retryable and is no longer treated as an authorization denial: it does not consume the
  denial budget and never drops the subscriber's local subscription refs.
- Releasing a publisher now releases only the stream ownership that belongs to the row being
  released, so a stream switch in flight on the same connection no longer drops the new stream's
  fencing; releasing a superseded player session no longer drops the replacement session's
  remote-play subscription.
- `MEDIA_EXEC_PUBLISH_DONE` is now emitted for sessions torn down through the abort path (retirement
  queue full, reaper unavailable/disconnected) and only after the output sinks have finished, so the
  documented publish/publish_done pair is always closed and a completion hook never sees an
  unterminated recording or a live HLS playlist.
- The `list_streams` benchmark uses its own server and a fixed seeded dataset (1,000 streams)
  instead of the rows the preceding `create_stream` benchmark happened to insert, so its published
  number no longer depends on host speed.
- `DELETE /api/v1/streams/{id}/players/{player_id}` now refuses to delete the default viewer, whose
  `play_key` equals `streams.play_key` (`409`), and the Raft `DeleteViewer` apply enforces the same
  invariant. Previously the stream kept advertising a play key that no longer authorized playback
  and could never be re-created (it stayed reserved by `streams.play_key`).
- Removing a cluster node now drops its heartbeat-derived caches (`peer_session_counts`,
  per-stream/per-viewer player maps, rejected peer addresses), and the cached session sums ignore
  peers the health tracker no longer knows. A removed node's frozen viewer counts could otherwise
  keep that viewer from playing on the surviving node until the process restarted.
- A release started by hand (`workflow_dispatch`) now runs the cross-server benchmark sweep too; it
  used to be skipped and only the HTTP API microbenchmarks were recorded.
- The Benchmarks workflow has a `release_tag` input to re-measure an already published release
  (asset, release notes and `bench/releases/<tag>.json`).
- A cluster init cache entry received over the wire is now fenced by its epoch: an owner superseded
  by a failover can no longer replace the current owner's staged metadata/headers/keyframe with its
  older-epoch copy. Same-epoch updates still replace the entry.
- A full media-output retirement queue no longer aborts the excess session on the RTMP poll thread
  (which could block it for the hook's SIGTERM grace plus `child.wait()`). A dedicated overflow
  worker owns those teardowns with a bounded backlog, so the poll thread never waits; when the
  backlog is full the excess session's sinks are disabled without emitting `publish_done`, and a
  sink worker that misses its shutdown timeout suppresses the completion hook rather than announcing
  an unflushed recording or playlist.
- `scripts/docker_cluster_ha.py` derives `SRC_ROOT` from its own checkout (overridable with
  `OPENRTMP_SRC_ROOT`) instead of a hard-coded path, and fails loudly when the source tree is
  missing, so the suite can no longer run silently against a stale destination copy.
- V2 media control frames are capped at 256 KiB on the write path as well as the read path, so a
  large control message is rejected locally instead of being sent and terminating the peer's media
  connection. Member-source pre-auth exemptions canonicalize IPv4-mapped addresses, so a dual-stack
  listener still recognizes plain IPv4 peers.
- Adversarial review fixes across auth, cluster, HLS, config, and media paths: superseded auth
  sessions are released independently of their pending state, player creation is rejected for a
  stream that is being deleted, the logger has a non-panicking stderr fallback, bind strings are
  trimmed before port parsing, ambiguous ownership acquires held by a local publisher are skipped,
  ownership tracking is cleared only for the released epoch, the startup key collision audit logs a
  non-reversible fingerprint, a vanished player row releases its HLS viewer slot, locally owned
  streams are skipped when a media peer resubscribes, and media timelines are reset only after local
  sessions drain.
- Raft snapshot capture now rejects stale captures when an apply advances during serialization and
  retries with bounded locked serialization, so a lagging follower cannot install a snapshot behind
  the leader and miss compacted log entries.

### Changed

- Requires `librtmp2` 0.15.0, which provides the safe server-construction path
  (`Server::from_config`), the E-RTMP v2 ModEx parser, and the protocol/client fixes documented in
  that release.
- Internal control-plane listener configuration is bundled into a struct
  (`ControlPlaneListenerConfig`), and the cluster test script derives its source root instead of
  duplicating path literals. No behavior change.
- Dependency updates: tokio 1.54, libc 0.2.191, rustls-webpki 0.103.16, and the pinned CI
  toolchain/install-action revisions.

## [0.6.5] — 2026-10-14

### Security

- State-changing admin routes (`POST`/`DELETE`) now check the Bearer token before any request body
  is read or parsed. Anonymous callers get `401` immediately (previously a non-JSON body was
  answered with `415` after the body had been buffered), so they can no longer probe body validation
  or make the server parse bodies. Authenticated clients are unaffected. The admin API still sends
  no CORS headers and has no cookie authentication.

### Changed

- Requires `librtmp2` 0.14.0. Its init-frame cache no longer caches malformed or empty AVC/HEVC (or
  multitrack) sequence-header configurations, so a bad header from one publisher cannot replace a
  valid cached one for late joiners, and a changed sequence header drops the stale cached keyframe.
- The cluster init cache applies the same rule: a changed AVC sequence header drops the staged
  keyframe of the previous configuration, an identical repeat keeps it.
- Cluster init-cache test fixtures now use structurally valid AVC records.

## [0.6.4] — 2026-10-14

### Added

- CORS for the public stats endpoints: `/stats`, `/stats-nginx`, `/stat.xsl` and the `?key=` form of
  `/api/v1/streams/:id/stats` answer with `Access-Control-Allow-Origin: *` on every response (live,
  offline, invalid or missing key, rate limited) and answer the `OPTIONS` preflight, so browser
  overlays (e.g. an OBS browser source) can read stats from another origin without a reverse proxy.
  Admin API routes and Bearer requests to the per-stream stats route get no CORS headers.

### Fixed

- A viewer-list lookup failure during delete-viewer fencing is reported as an error instead of an
  empty viewer set.
- An installed app snapshot that omits the API token clears the stored token. An omitted cluster id
  leaves the existing cluster identity in place.
- Dropping a fast publisher while a player remains on the connection keeps that player's stream
  identity.
- A membership snapshot that predates a join no longer deletes the peer addresses recorded by that
  join.

### Changed

- Depends on librtmp2 `0.13.0`. A deferred publish/play authorization now carries the request id
  from that release, and the completion is applied only to that request.

## [0.6.3] — 2026-10-10

### Added

- CI benchmark workflow: every merge to `main` and every release runs the HTTP API microbenchmarks
  and the cross-server RTMP sweep (nginx-rtmp, MediaMTX, SRS, LiveForge), compares the result with
  the last release and updates the CI block in `BENCHMARKS.md`; releases attach their results to the
  GitHub Release. History is kept in `bench/` on `main`. See `docs/ci-benchmarks.md`.

### Changed

- Depends on librtmp2 `0.12.0`, which adds native Windows support, puts the transport socket into
  non-blocking mode on Unix (a plaintext send on macOS could block) and closes a connection whose
  publish/play authorization timed out.
- `BENCHMARKS.md` compares against MediaMTX v1.21.2, nginx 1.31.6 with nginx-rtmp-module master
  (built from source), SRS 8.0 and LiveForge main.
- The build, clippy and release jobs use `--locked`, so they fail instead of building a dependency
  graph that differs from the committed `Cargo.lock`. The Docker image and the release test run do
  too.
- CI runs clippy with the `cluster` feature as well; the Docker image ships with it.
- The release workflow refuses a tag that does not match the crate version in `Cargo.toml`. A
  dispatch for an existing tag builds, tests, packages and publishes the Docker image from that
  tag's commit; a new tag is created at the commit that was built instead of the default branch's
  current head.
- `LRTMP2_RTMP_SHARDS` logs a warning for an unparsable value, and when an explicit shard count
  multiplies the per-address RTMP caps (they are counted per shard).

### Fixed

- HTTP behind a local reverse proxy with a dual-stack `HTTP_BIND` (`[::]:…`): IPv4 clients arrive as
  `::ffff:a.b.c.d`, so `HTTP_TRUSTED_PROXIES=127.0.0.1` never matched and `X-Forwarded-For` was
  ignored, putting every client into the proxy's rate-limit bucket. IPv4-mapped addresses are now
  compared and bucketed as plain IPv4.
- Docker: building against a sibling `librtmp2` checkout (monorepo context or `LIBRTMP2_REF`)
  silently used the crates.io release, because the override still patched the old git source. The
  checkout now replaces the dependency as a path dependency, whatever its version.
- `docker-compose.yml` referenced `ghcr.io/OpenRTMP/librtmp2-server`, which Docker rejects (image
  names must be lowercase).
- The `Update Cargo.lock` workflow no longer runs on tag pushes, where it could not push and failed.
- Publish rename on the same connection: the previous route is ended right away instead of keeping
  the other shards' inject claim until the stale timeout, and relay delivery to the renamed stream's
  players resumes.
- A frame from a dead publisher that overwrote a route owner is repaired without announcing a
  spurious route end, and a route renamed away and re-claimed in the same batch is not reported as
  ended.
- Player cap: deactivating a viewer keeps in-flight player reservations counted, so the cap cannot
  be exceeded while their rows are still being written.
- Unsubscribing no longer lets one connection drain other connections' references to a shared
  subscription (which stalled live players), and an abandoned play role releases exactly one remote
  subscription reference.
- The init cache is evicted per stream even when the stream's app can no longer be resolved.
- Cluster: a removed node is dropped from the health tracker, a resumed learner stays publish-gated
  until promoted, the post-auth media hello read is bounded by the authentication timeout, only
  media frame bodies (not idle waits) have a read deadline, and superseded inbound media readers are
  stopped.
- Cluster: stale ownership rows left by a previous run are released with epoch fencing, so a stream
  the node re-acquired after restart is never deleted. Each pass releases a bounded batch, and the
  batches after startup are drained off the heartbeat path.
- Cluster: kicked publishers release their routes through the regular disconnect path.
- Cluster: JSON-decoded media messages enforce the same `app`/`stream` name caps as the binary v2
  decoders.
- Raft snapshots: building, installing and membership applies are serialized, so a snapshot can no
  longer regress below `last_applied` or record the wrong voter set.
- `CLUSTER_BANDWIDTH_MAX_MBPS` rejects `nan`/`inf`, which disabled load-based draining.
- An output sink whose FFmpeg child stalls is marked failed so the monitor kills the child instead
  of leaking it and its thread.
- `scripts/run_rtmp_benchmarks.sh`: legs that delivered no frames or whose `bench_relay` failed are
  rejected, nginx runs in the foreground so the sweep can stop it, and `STRACE_SECS=0` is refused
  when strace sampling is on.

### Documentation

- README: recording, HLS, push relay and exec hooks are listed as implemented (they were described
  as missing); DASH, LL-HLS, WebRTC, SRT and ABR are named as unsupported. The `librtmp2` version is
  0.12.0, and `LRTMP2_RTMP_SHARDS` is documented.
- `.env.example`: `RTMP_MAX_CONNECTIONS` is shared by all listeners (it said "per listener").
- The README terminal demo is re-recorded against the current server: the `POST /api/v1/streams`
  call sends `Content-Type: application/json` (required by the API), the generated keys are stored
  in shell variables, and the session shows live stats after ffmpeg publishes.

### Security

- `LOG_FILE` is opened with `O_NOFOLLOW` on Unix, so a symlink placed at the configured log path
  cannot redirect logging into another file such as the database.

## [0.6.2] — 2026-10-02

### Added

- Cluster media backpressure is live-media aware: every media connection has a `LiveMediaQueue`
  (message, byte and **age** bounds) that, when a peer falls behind, drops the stale frames of the
  affected stream and resumes at the next resync point (a keyframe, or any audio frame on an
  audio-only stream) instead of replaying a stale backlog. Codec headers, metadata and control
  messages are protected, eviction is per stream so one overloaded stream does not hurt the others,
  and an oversized frame is refused without emptying the queue. New setting
  `CLUSTER_MEDIA_MAX_AGE_MS` (default 3000, experimental).
- Queue depth/age, drops by class, resyncs, write timeouts, reconnects and the protocol version per
  media peer in `GET /api/v1/cluster` (`media`).
- Media protocol v2: `MediaFrame` and `InitCache` travel as compact binary records with the raw
  payload instead of a JSON number array (2–4× fewer bytes), and carry librtmp2's codec-neutral
  delivery hint. v1 stays supported (a v2 node falls back to v1 against a v1-only node), so rolling
  upgrades work in any order.
- `scripts/run_rtmp_benchmarks.sh`: `LOAD_VIEWERS` (e.g. `500 1000 2000 5000`), `BENCH_SERVERS`,
  `BENCH_PHASES`, `SERVER_BIN`, a `load-summary` line with CPU seconds, peak RSS, delivered Gbit/s
  and CPU core-seconds per delivered Gbit, and optional `perf stat` / `perf record` / `strace -c`
  sampling.

### Changed

- The RTMP poll loop no longer takes the bridge's shared connection-map lock several times per
  connection and tick for work that has no effect: stream delete handling and play-key revocation
  are skipped when nothing was deleted or revoked this poll, the session lookup is skipped for
  connections already tracked as publishing/playing, and RTT and player stats are handed to the
  bridge at its own once-per-second cadence (player stats immediately when a rebase is armed). 7-14
  % less server CPU at 500-2000 viewers on the same load, unchanged memory and join latency; see
  `BENCHMARKS.md`.
- `ExportQueue` and `InjectQueue` share one class-aware eviction policy (heaviest stream first,
  `Droppable` before `ResyncPoint` before `Critical`); the documentation now matches the behaviour
  (the inject queue always evicted, it never rejected new frames).
- `CLUSTER_MEDIA_QUEUE_MB` is documented with its real default (64).
- Depends on librtmp2 `0.11.0` (`DeliveryHint` / `Server::drain_exported_relay_frames_with_hints`).

## [0.6.1] — 2026-09-28

### Changed

- Depends on librtmp2 `0.10.2`: relayed frames are shared by all viewers and sent with one vectored
  write per viewer per poll, and new viewers get their first frames in the same write as
  `NetStream.Play.Start`. With 1000 viewers on one stream the server holds 32 MiB instead of 59 MiB
  at the same CPU, and the 1000-viewer join averages 32.6 ms (93.8 ms p95), the lowest of the
  compared servers.
- Code analysis now tracks new code per release: the crate version is passed to SonarCloud with
  every scan.

### Fixed

- The in-memory fast path for publish and play authorization now rejects keys shorter than 32
  characters, like the database path does. A short key left over from an old database could
  otherwise still publish or play.

### Tests

- The real server entry point (`ServerApp::run_until`) now runs in the test suite: startup, HTTP
  API, sharded RTMP relay, deleting a live stream, recording, publish hooks and shutdown.
- New tests for media outputs (recording, HLS, push, hooks), the cluster (manager, Raft state
  machine, media relay, control plane) and the HTTP API error paths. Line coverage is 93%, up from
  64%.

### Internal

- `ServerApp::run_until` is split into small functions; the RTMP shard poll loop lives in its own
  struct. Behaviour is unchanged.

## [0.6.0] — 2026-09-27

### Changed

- Package version `0.5.0` → `0.6.0`. Publishes and plays are now confirmed before their session row
  is committed (see below).
- Depends on librtmp2 `0.10.1` (chunk-stream cap, client acknowledgements and E-RTMP parsing fixes).
- A publish or play whose key is in an up-to-date in-memory snapshot of the enabled stream and play
  keys is answered on the RTMP thread at once. The auth worker writes its session row right after,
  ahead of the connection's close. One active publisher per stream is still enforced by the
  database: a publisher that loses that check, or a session whose row can't be written, is
  disconnected. The per-key viewer limit counts sessions whose row is still pending. Unknown or
  stale keys, a repeated publish or play on the same connection, HA clustering and every rejection
  still go through the auth worker as before. The snapshot is invalidated by an SQLite update hook
  on `streams` and `stream_viewers` and rebuilt by the worker, off the reply path. If the server
  crashes between the reply and the write, that session's row is missing; session rows are reset on
  every start anyway.
- Sequential connect+publish averages 0.30 ms and a 100-viewer join 3.6 ms on the benchmark box,
  ahead of MediaMTX and LiveForge on every latency row. `BENCHMARKS.md` now benchmarks SRS at its
  8.0 release and reports the mean of three full sweeps plus three interleaved rounds.

### Fixed

- `scripts/run_rtmp_benchmarks.sh` recorded the launch subshell's PID instead of the server's, so
  MediaMTX, SRS and LiveForge kept running through every later leg and skewed its results. Each
  server now runs as a direct child of the script and is stopped after its leg.
- HA clustering: a transient `accept` error on the media plane or the control plane no longer stops
  that listener; it is logged and retried.
- HA clustering: `CLUSTER_DRAIN_THRESHOLD` / `CLUSTER_RESUME_THRESHOLD` environment overrides now
  win over absolute Mbps values from the config file. An unparseable override is ignored and keeps
  the file value.
- A publish authorization completing after its connection closed no longer leaves a stale entry in
  the publish-generation map.
- HA clustering: a node that rejoins under its previous node ID (for example after being rebuilt
  with an empty database at a new address) is only accepted once the old member is fenced (down or
  leaving), and a follower forwards the rejoin to the leader. A duplicate ID can no longer redirect
  replication away from a live voter.
- HA clustering: RTMP connection closes are queued on the auth worker behind pending authorizations
  instead of running inline (except during shutdown), and the worker is drained at shutdown before
  the cluster coordinator is torn down.
- HA clustering: Raft snapshot installs no longer time out on every attempt (the 200 ms default was
  below one chunk's round trip). Chunks are 1 MiB, the snapshot body gets its own read deadline, and
  a peer's declared snapshot frame size is capped before any read budget is reserved.

## [0.5.0] — 2026-09-25

### Changed

- Package version `0.4.3` → `0.5.0` (RTMP connections are now sharded across CPUs by default, see
  below).
- The benchmark numbers in `BENCHMARKS.md` were measured against librtmp2 0.10.0 (per-player flow
  control, frames chunked once per fan-out, compact chunk headers).
- The RTMP poll loop waits on a persistent `epoll(7)` set on Linux, updating registrations only for
  connections that changed, instead of rebuilding and passing every fd to `poll(2)` on each tick
  (`poll(2)` remains the fallback).
- Connections with queued outbound bytes are also polled for writability, so a player whose socket
  buffer filled mid-frame is flushed as soon as it can take more data rather than on the next
  inbound packet or poll interval.

- Periodic publisher/player stats (bytes, bitrate, RTT) are no longer written to SQLite from the
  RTMP poll threads, one transaction per connection per second. The poll threads now only queue the
  latest row in memory and a `db-stats-flush` thread writes all queued rows in a single transaction
  once a second (and once more on shutdown). This removed the main per-viewer stall on the relay
  loop: on the benchmark box, join latency for 100 concurrent viewers dropped from ~40 ms to ~27 ms
  on average (p95 ~58 ms to ~32 ms). The `WHERE active=1` guard is unchanged, and full-row updates
  drop any queued stats for their row, so a late flush cannot revive a released session or leak into
  a reactivated one.

- When only a listener is ready, the poll loop now returns immediately so the new connection is
  accepted at once. It used to sleep up to 10 ms first on every such wake (a guard against spinning
  on a listener the server can't service, e.g. under per-IP caps), which added that delay to nearly
  every new connection. The sleep now only happens when the previous wake was also listener-only and
  no connection was accepted in between. Single viewer join latency on the benchmark box dropped
  from ~15 ms to ~4 ms, 100-viewer join from ~35 ms to ~17 ms on average.

- Publish/play authorization results now wake the RTMP poll loop through an `eventfd` registered in
  its epoll set, instead of waiting for the next poll tick (up to 1 ms while connections are
  negotiating, one per auth). The hot authorization and stats statements (`publish_key` lookup,
  publisher/player inserts and the active-publisher count, stats updates) now use cached prepared
  statements instead of being re-parsed per call. Sequential connect+publish latency dropped from
  ~1.8 ms to ~0.6 ms on the benchmark box, on par with MediaMTX (~0.8 ms) and LiveForge (~0.7 ms)
  even though this server also authenticates every publish against SQLite.

- Closing a connection no longer writes to SQLite on the RTMP poll thread. `on_close` (deactivating
  the connection's publisher/player rows) now runs on the auth worker, through the same FIFO queue
  as publish/play authorization, so a release is still applied before any later authorization on the
  same stream. Each close used to stall the poll loop for every connection on the shard while it
  waited for the shared SQLite connection, which showed up whenever many clients disconnected at
  once. Falls back to the inline call when the queue is full, and stays inline with HA clustering
  active (Raft ownership releases must finish before shutdown). Concurrent connect+publish (30
  parallel) improved from ~9.5 ms to ~8.2 ms on average (p50 7.4 -> 6.1 ms).
- The listener backoff added above now detects accept progress by the newest connection id instead
  of the connection count, which stayed flat (and triggered a needless 10 ms sleep) when accepts and
  closes cancelled out.

- After applying a publish/play authorization the poll loop re-polls immediately instead of sleeping
  a 1 ms tick first: the new player's cached codec headers and keyframe are only sent inside the
  next `server.poll`, and with Play.Start already flushed nothing woke the wait early. Single-viewer
  join latency dropped from ~2.3 ms to ~1.2 ms (p50 over 20 joins), ahead of LiveForge (~1.3 ms) and
  MediaMTX (~1.3 ms) on the same box.

- Group commit for session writes. The auth worker now takes every job already queued (up to 32
  publish/play authorizations and connection closes) and runs them in one SQLite transaction, each
  job in its own savepoint so it still succeeds or rolls back on its own. Replies go out only after
  the shared commit. The DB connection lock is re-entrant so the worker can hold it across the
  group, and every inner transaction goes through `DbTx`, which becomes a savepoint inside an open
  batch. With HA clustering active jobs still run one at a time (publish authorization may wait on
  Raft, whose apply path needs the same connection). 30 concurrent connect+publish: ~7.9 ms -> ~5.6
  ms on average, p95 ~16 ms -> ~7 ms.

- RTMP connections are now spread over several poll threads by default. When `LRTMP2_RTMP_SHARDS` is
  unset the server runs one `SO_REUSEPORT` shard per available CPU, up to 4, wherever that can't
  change behaviour: media outputs (recording/HLS/push/exec), HA clustering and a configured
  per-address connection cap still force a single shard, and `LRTMP2_RTMP_SHARDS=1` restores the
  single-thread loop. The global `max_connections` cap stays exact across shards: each shard's cap
  is set before every poll to what the other shards leave free, and any overshoot from simultaneous
  accepts is trimmed (newest unauthorized connections first).
- Cross-shard relay no longer waits for the receiving shard's next poll tick. The sending shard
  signals the target shard's `eventfd` after queueing a frame, and a shard that injected relayed
  frames re-polls immediately so they are flushed to its players at once. Before this, sharding
  added up to 50 ms of latency to every relayed frame on idle shards, which is why
  `LRTMP2_RTMP_SHARDS=4` showed no gain before. On the 4-vCPU benchmark box (4 interleaved rounds, 1
  vs 4 shards): 30 concurrent connect+publish ~4.9 -> ~3.6 ms on average, 100-viewer join ~16.5 ->
  ~10.3 ms on average (p95 ~28.6 -> ~22.5 ms), with every viewer still receiving the full frame
  rate.

### Fixed

- A failed `COMMIT`/`RELEASE` in a DB transaction now rolls the transaction (or savepoint) back
  instead of leaving the shared SQLite connection inside an abandoned transaction, where a failed
  operation inside a group commit could still be persisted by the outer commit.
- Connection closes are always queued on the auth worker behind any authorization still queued for
  the same connection, even when the authorization queue is full. The old inline fallback could run
  `on_close` first, after which the late authorization recreated an active publisher/player row for
  a dead connection that nothing released.
- A failed group commit no longer leaves rows active. Connection closes run outside the
  authorization group (a deactivation rolled back with it was never retried, blocking the stream's
  publisher slot or a play-key slot until restart), and rows that the group's authorizations had
  replaced (e.g. a publisher switching streams) are deactivated again after the rollback.
- `scripts/run_rtmp_benchmarks.sh` resolves relative `MEDIAMTX_BIN`/`SRS_BIN`/ `LIVEFORGE_BIN` paths
  before starting each server from its work directory.
- With RTMPS enabled and several shards, the global `max_connections` cap is split into fixed
  per-shard shares instead of the per-tick budget, because librtmp2 counts TLS handshakes in
  progress against the cap and other shards can't see them.
- When a publisher stops, the other shards release its relayed route right away instead of holding
  the inject claim (and the old codec headers) until the 120 s stale-route timeout.
- `scripts/run_rtmp_benchmarks.sh` used unprefixed `RTMP_BIND`/`HTTP_BIND`/ `LOG_LEVEL` variables
  the server does not read, and hit the admin API rate limit while provisioning streams.

## [0.4.3] — 2026-09-24

### Fixed

- Wildcard RTMP/RTMPS binds (`0.0.0.0`) now serve IPv6 as well as IPv4 when IPv6 is available. The
  server probes the actual `IPV6_V6ONLY` socket mode, adds a separate IPv4 listener only when
  required, and falls back to IPv4 cleanly on hosts or containers with IPv6 disabled.
- Prevent the RTMP poll loop from busy-spinning when listener readiness cannot be serviced at the
  configured connection cap, and bound the fast-poll first-frame wait so a publisherless player
  cannot pin the 1 ms interval.
- Preserve and actively recover cluster peer media addresses after restart; subscriptions created
  before an owner media address is learned are retained and replayed once the peer becomes
  reachable.
- Keep viewer revocation markers long enough for cross-shard propagation so active sessions are
  reliably revoked before garbage collection removes the marker.

### Changed

- Depends on `librtmp2` `0.9.3`.
- SonarCloud now imports Rust LCOV coverage before evaluating the quality gate.
- Package version `0.4.2` → `0.4.3`.

## [0.4.2] — 2026-09-23

### Changed

- Depends on `librtmp2` `0.9.2` (now a normal crates.io version requirement again instead of the
  temporary git-commit pin used while the sharding support it needs was still unreleased).
- Package version `0.4.1` → `0.4.2`.

## [0.4.1] — 2026-09-23

### Security

- Update `librtmp2` to `0.9.1`, pulling in the upstream fix that requires explicit publish/play
  authorization for shared-object-observer-only server configurations instead of allowing
  publish/play and relay implicitly.

### Changed

- Depends on `librtmp2` `0.9.1`.
- Package version `0.4.0` → `0.4.1`.

## [0.4.0] — 2026-09-23

### Changed

- Publish/play authorization now runs on a dedicated worker thread instead of blocking the RTMP poll
  thread, using `librtmp2`'s `AuthorizationResult::Pending` API; the poll loop denies a request
  rather than blocking when the worker's request queue is full.
- Play authorization resolves with a single JOIN query instead of two separate lookups.
- The per-viewer connection cap and cluster-heartbeat viewer count read an in-memory counter kept in
  sync with SQLite under the same lock, instead of a `SELECT COUNT(*)` per join.
- The poll loop takes an immediate fast tick right after an asynchronous authorization decision
  resolves, instead of waiting for the next scheduled interval.
- Depends on `librtmp2` `0.9.0`.
- Package version `0.3.0` → `0.4.0`.

## [0.3.0] — 2026-09-18

### Added

- Recording, HLS, push-relay, and exec media outputs, wired into the RTMP and HTTP lifecycle (HLS
  and push outputs require FFmpeg on `PATH`); see the updated documentation for configuration.
- Depends on `librtmp2` `0.8.1`.

### Security

- HLS viewer requests now count against `MAX_CONNECTIONS_PER_PLAY_KEY` (including cluster-remote
  RTMP viewer counts), closing a gap where RTMP play was capped at five sessions per key but HTTP
  HLS clients were unlimited.
- Recording and HLS output directories/files are created with private permissions (0700/0600,
  mirroring the existing SQLite hardening) instead of world-readable under the default umask.
- The new HLS output module validates active-session path resolution stays contained under the
  configured media root.
- `LRTMP2_DB` is opened with `SQLITE_OPEN_NOFOLLOW`, rejecting a symlinked database path a local
  attacker planted before startup.
- Cluster control-plane and media-plane frame reads are now capped by a process-wide in-flight byte
  budget, closing a `CLUSTER_SECRET`-only memory-exhaustion DoS from parallel max-size frames.
- The per-IP cluster auth-failure tracker now LRU-evicts only non-throttled buckets once full
  instead of rejecting every new source IP — including ones presenting a valid `CLUSTER_SECRET` —
  once its 10k-entry map filled.
- A failed cluster join no longer poisons `ClusterMeta` state.

### Fixed

- Cluster owners fan out live `MediaFrame`s on the subscriber inbound session and retry a rejected
  `Subscribe` on protocol `Error` instead of dropping it; standalone stream delete honors
  `pending_delete` and refuses removing the last play key.
- Cluster `InitCache` timeline remapping is staged and saturates at `u32::MAX` instead of
  overflowing, and deleted streams are no longer pruned by live-session presence during Raft delete
  ambiguity.
- Stats/RTT flushes from stale cluster nodes can no longer resurrect a session that was already
  released (guarded by `active=1`).
- HLS redirect path resolution moved off the async request path via `spawn_blocking`, avoiding a
  blocking `fs::canonicalize` call in an async handler.

### Changed

- GitHub Actions pinned to full commit SHAs (Dependabot keeps them current).
- Package version `0.2.2` → `0.3.0`.

## [0.2.2] — 2026-09-03

### Security

- `CLUSTER_SECRET` is validated at startup with the same 32-256 character rules as
  `LRTMP2_API_TOKEN`, and repeated failed cluster control-plane auth attempts are locked out.
- Cluster media-plane `Subscribe` is rejected unless the peer is a configured standby replica or
  reports active local players for the stream, closing a secret-only stream-siphoning path.
- Cluster `admin_proof` digests are tracked per node so a captured `ClientWrite`/membership proof
  cannot be replayed, without breaking plaintext heartbeat accounting.
- Cluster join peer-address validation rejects loopback, link-local (including cloud metadata
  addresses), unspecified, and multicast targets when minting or accepting join proofs, closing an
  SSRF path.
- Plaintext (non-mTLS) clusters ignore heartbeat routing updates that would let any `CLUSTER_SECRET`
  holder hijack an existing member's `node_id`.

### Fixed

- Dual-role connections update RTT for both the publisher and player side instead of only one;
  `find_group` stats lookup no longer panics via `unwrap`, using an index-based lookup instead.
- Docker multi-arch release builds use the `rust-musl-cross` builder so `linux/riscv64` compiles
  (the plain `rust:alpine` image has no riscv64 manifest); musl cross builds vendor OpenSSL instead
  of relying on the host toolchain.

### Changed

- Bump the `librtmp2` dependency to the crates.io release **0.8.0** (FCPublish/releaseStream, AMF3
  shared objects, HDR colorInfo, ExVideo/ExAudio write helpers, E-RTMP v2 reconnect, and the
  publish/ play/shared-object auth and budget-hardening fixes described in that release's own
  changelog).
- Package version `0.2.1` → `0.2.2`.

## [0.2.1] — 2026-08-10

### Security

- All durable control-plane `ClientWrite` commands require `admin_proof`, including stream ownership
  (not only token/stream admin mutations).
- Peer `AdminDrain` / `AdminResume` carry and verify `admin_proof`.
- Network `DrainStream` / `RevokeViewer` hints are ignored unless local durable state already shows
  pending delete or a missing viewer.

### Fixed

- Dual-role RTMP connections release only the deleted publish or play role; `pending_relay` is
  cleared; the TCP connection is kicked only when no authorized role remains.
- Async stream delete drains are capped (300s). Stuck ConnState roles are abandoned with ownership
  release, media unsubscribe, and force-close so finalize cannot hang forever.
- `relay_key` is not pointed at a stream that is still in `deleted_streams` when a role release
  fails mid-drain.
- `admin_proof` is computed only on `ForwardToLeader` so local-leader Raft writes (e.g. health /
  ownership) work before session hooks are registered.
- Docker image builds again on Alpine/musl (builder + runtime) instead of a glibc binary under
  Alpine/`gcompat` (container exit 127). Musl release links with `openssl-libs-static`.

### Changed

- Package version `0.2.0` → `0.2.1`.

## [0.2.0] — 2026-08-09

### Added

- Optional high-availability clustering behind Cargo feature `cluster` (OpenRaft 0.9.24 control
  plane, SQLite state machine, media mesh on ports 1940/1941). Runtime default remains
  `CLUSTER_ENABLED=false` (standalone unchanged). See `docs/clustering.md`.
- `StateCoordinator` routes durable stream/viewer/token/ownership mutations through local SQLite or
  Raft.
- Authenticated cluster APIs: `GET /api/v1/cluster`, `/nodes`, `/streams`,
  `POST .../nodes/{id}/drain|resume`, `DELETE .../nodes/{id}`; health includes panel-shaped
  `cluster` block when enabled.
- Raft `CreateStream` carries a pre-generated default viewer for identical replica applies;
  StatsProxy for non-owner stream stats.
- Multi-node loopback tests in `tests/cluster_ha.rs`.
- Depends on `librtmp2` 0.7.0 (`rev` pinned to the main merge of OpenRTMP/librtmp2#202).
- Follower durable writes forward to the Raft leader over the authenticated control plane
  (`ClientWrite`); clients never need leader discovery.

### Fixed

- Outbound media-peer readers stamp the authenticated peer id so inbound `MediaFrame`/`InitCache`
  require `accepts_owner` (same fence as direct accepts).
- Failed outbound `Subscribe` try_send rolls back the subscription refcount so later players can
  retry instead of assuming the owner is already forwarding.
- Standalone Docker builds pin the cloned `librtmp2` checkout to `Cargo.toml`'s `rev` (override with
  `LIBRTMP2_REF`) instead of tracking moving `main`.
- Join rejects address replacement for an already-active member node id until that member is `DOWN`
  or `LEAVING`.
- Session-hook force-unpublish/drain clones hooks before nested lock re-entry (membership Leaving,
  isolation reconcile, ownership sync).
- Heartbeats carry per-viewer player counts; play admission enforces the per-play-key connection cap
  cluster-wide against that cache.
- Failed first `Subscribe` rolls back only a sole refcount; concurrent holders keep their refs and
  get a retry send so they are not stranded without wire Subscribe.
- A node pruned out of Raft membership enters `Leaving`, force-drains, and force-unpublishes local
  streams so it does not keep serving after removal.
- `force_drain` sets the manual-drain flag without weakening stronger health states
  (`Leaving`/`Isolated`/`Down`/`Learner`) to `Draining`.
- Raft state-machine apply treats every `ClusterResponse::Error` as a storage failure so
  `last_applied` cannot advance past a partial mutation.
- Followers that are already members may proxy `JoinRequest` for a fresh learner to the leader (join
  via non-leader `CLUSTER_JOIN` address).
- Outbound media TLS handshakes are bounded by the same auth timeout as the control plane.
- Timed-out `BeginDeleteStream` keeps the local delete marker and schedules finalize reconciliation
  instead of abandoning the workflow.
- Inbound media accepts are capped (`MAX_MEDIA_CONN_INFLIGHT`) like control connections.
- Quorum recovery counts reachable `ISOLATED` peers so a restored majority can leave isolation.
- Snapshot restore emits `DrainStream` for pending-delete streams and `RevokeViewer` for players
  whose viewer row did not survive.
- Stream-switch publish rejects when prior ownership release fails (keeps the prior epoch; rolls
  back the new claim) instead of leaking the old owner.
- Ownership changes preserve media subscription refcounts per active player; unreachable peers keep
  their last cached session counts individually.
- Init-cache fields are cleared when the ownership epoch changes.
- Exported relay frames are stamped only with the publisher connection's claimed epoch (no
  durable/current-stream fallback).
- File-based absolute drain/resume Mbps thresholds re-ratio when `BANDWIDTH_MAX` is overridden via
  process env.
- Ambiguous timed-out acquires stay queued until the ownership row appears (or is superseded)
  instead of being dropped on the first empty lookup.
- Ownership sync force-unpublishes local publishers when the applied owner moves away from this node
  after Raft catch-up.
- Failed ownership releases on publisher close are retried from the RTMP poll loop; removed-node
  ownership cleanup is queued when the release write fails.
- `FinalizeDeleteStream` deletes only while `pending_delete=1`, so stale recovery cannot wipe a
  re-enabled stream.
- Snapshot restore drains live sessions for streams fully absent from the snapshot (not only
  pending-delete ids).
- Media peer reconnect aborts a blocked reader; control-plane snapshot RPCs accept up to the 64 MiB
  frame limit.
- Cluster status `healthy_nodes` excludes `ISOLATED` peers (same predicate as per-node `healthy`).
- `scripts/docker_cargo_test.py` exits nonzero when any cargo suite fails.
- `AcquireStreamOwner` on a missing stream returns `NotFound` (not storage `Error`) so Raft apply
  cannot stall after a racing finalize-delete.
- Inbound media frames require the authenticated peer to be the recorded owner (node id + epoch),
  not epoch alone.
- Topology resume fallbacks skip the local node; cluster Mbps totals include peer heartbeat load;
  snapshot control RPCs use a 120s round-trip budget; member-forwarded admin `ClientWrite` commands
  are accepted on the control plane; Docker monorepo builds `[patch]` the sibling `librtmp2` path.
- Ownership acquire rejects disabled/pending-delete streams; peer session caches survive DOWN until
  ownership release; standby placement skips unavailable peers; invalid cluster boolean env
  overrides error; concurrent last-viewer delete races return 400; security test matches
  control-plane policy.

### Changed

- Package version `0.1.9` → `0.2.0`.
- Official Docker image builds with `--features cluster`; clustering stays disabled unless
  configured. Compose documents ports 1940/1941.

## [0.1.9] — 2026-08-06

### Security

- The HTTP rate limiter's route classification for `/stats*` now matches only the exact `/stats` and
  `/stats-nginx` paths; previously any unmatched path starting with `/stats` (e.g.
  `/stats-<random>`) got its own bucket, letting a client mint unbounded rate-limit buckets by
  hitting unique unmatched paths instead of falling under the shared default bucket.
- The admin API rate limiter now previews Bearer authentication before bucketing: authenticated
  `/api/*` requests still draw from `HTTP_RATE_LIMIT_API` as before, but unauthenticated `/api/*`
  requests — including the public `GET /api/v1/health` — now draw from `HTTP_RATE_LIMIT_DEFAULT`
  under a separate "public" bucket instead of the authenticated admin budget. This closes a path
  where a client sharing an IP with an admin (NAT, reverse proxy) could exhaust the admin API's
  request budget without a valid token. `/stats` and `/stats-nginx` again track independent budgets
  from each other.
- `publisher_update`/`player_update` now re-validate the single-active- publisher and per-viewer
  connection-cap invariants when a row transitions into an active slot (or moves to a different
  stream/viewer while active), closing a path where an RTMP stream-switch rollback could leave a
  "ghost" active row that blocked new publishes until restart.
- Publish/play rejections that occur after a successful key lookup (disabled stream, pending delete,
  publisher slot already taken, play connection cap) now count toward the per-IP auth-failure
  rate-limit budget, closing a side channel that let a remote peer distinguish a valid key from a
  guess by whether the attempt consumed rate-limit quota.
- `/stats`, `/stats-nginx`, and `GET /api/v1/streams/{id}/stats` now return identical "offline"
  responses for an invalid `stats_key` and a stream with no active publisher, closing the
  `stats_key` enumeration oracle for that case. `/stats-nginx` can still distinguish a valid key
  from an invalid one when the stream has an active player but no publisher, since its response
  includes connected-viewer data.

### Fixed

- `-p`/`-w` CLI overrides no longer rewrite `RTMP_BIND`/`HTTP_BIND` to `0.0.0.0:{port}`; they now
  replace only the port and preserve the configured host (including bracketed IPv6 literals), so
  overriding the port no longer silently exposes a previously localhost-only listener on all
  interfaces.
- `publisher_update`/`player_update` skip their active-slot uniqueness/cap re-check on routine
  stats-flush updates that leave a row's slot unchanged (`active=true`, same stream/viewer), instead
  of re-running the indexed scan on every periodic update.

## [0.1.8] — 2026-07-24

### Added

- `RTMP_MAX_CONNECTIONS_PER_ADDR` / `LRTMP2_RTMP_MAX_CONNECTIONS_PER_ADDR` configure the maximum
  number of active RTMP/RTMPS connections accepted from one source IP.
- `RTMP_MAX_PENDING_TLS_PER_ADDR` / `LRTMP2_RTMP_MAX_PENDING_TLS_PER_ADDR` independently configure
  the number of incomplete RTMPS handshakes retained per source IP. Both per-IP settings default to
  `i32::MAX` in the server application to preserve the previous behavior for deployments behind NAT,
  load balancers, or proxies; operators can opt into stricter limits explicitly.

### Changed

- Bump the `librtmp2` dependency to the crates.io release **0.5.0**. This includes the new
  `ServerConfig::max_connections_per_addr` field, so both server and test configuration literals now
  set the active-connection and pending-TLS per-address limits explicitly.
- README and `.env.example` now document both the `.env` names (`RTMP_*`) and direct
  process-environment overrides (`LRTMP2_RTMP_*`), including the remaining global admission-control
  backstop when the per-IP TLS limit is effectively disabled.

### Security

- The `librtmp2` 0.5.0 upgrade closes post-connect idle-slot exhaustion, separates active-connection
  and pending-TLS per-IP admission caps, bounds accept-loop work per poll, and prevents stalled
  partial RTMP messages from retaining large duplicate chunk scratch buffers.
- Cached init-frame replay is deduplicated and rate-limited, publisher cache eviction is isolated
  per publisher, and multitrack codec authorization validates every contained track.

### Fixed

- The inherited RTMP session teardown paths now consistently clear publish/play/paused state,
  refresh the idle grace window only after real active-to-idle transitions, and allow valid
  connections to publish or play again without being prematurely disconnected.
- Reconnects are no longer rejected against stale per-IP connection counts, and newly accepted
  sockets are processed during the same server poll tick.
- Client AMF3 data handling avoids an unnecessary intermediate payload copy.

## [0.1.7] — 2026-07-21

### Added

- Connection and access logging aligned with srt-live-server style: RTMP
  accept/publish/play/release/disconnect and kicks now include the peer `IP:port`, and HTTP
  `/stats`, `/stats-nginx`, `/stat.xsl`, and per-stream stats requests log client IP, status, and
  stream id. Admin stream/play-key mutations and HTTP 429 rate-limit hits are logged with client IP
  as well.
- Docker startup logs now print an OpenRTMP ASCII banner followed by the `librtmp2-server` name and
  running image version. Release builds embed the workflow version, while local builds fall back to
  the package version from `Cargo.toml`.

### Security

- Bump the `librtmp2` dependency to the crates.io release **0.4.2**, which bounds
  `Client::publish()`/`Client::play()`'s blocking AMF exchange to the configured connect-timeout
  wall-clock deadline instead of allowing indefinite blocking, strictly UTF-8-validates route
  strings (app/stream names), rejects embedded NUL bytes in `read_string_checked()` instead of
  copying them, and has the server session layer reject empty app/stream names and gate metadata
  relay to players on callback registration.

### Fixed

- (via the `librtmp2` 0.4.2 bump) `bytes_received` tracking now uses 64-bit integers instead of
  32-bit, so pacing stays correct after a connection exceeds 4 GiB of inbound data. Client
  Aggregate-message playback now passes sub-tag slices directly to callbacks instead of cloning each
  into separate vectors.

## [0.1.6] — 2026-07-18

### Fixed

- Release the DB publisher/player role and sync `relay_key` when a session drops publish/play
  without closing the TCP connection (FCUnpublish / closeStream / publish↔play switch), instead of
  leaving stale role and relay-routing state behind.
- `release_publisher`/`release_player` now retry the DB deactivation on failure and arm a stats
  rebase for the connection's next session, instead of losing track of an `active=1` row or
  misattributing prior-session bytes to the next one.
- Restart the idle-eviction window and re-enable relay when a role survives mid-session teardown, so
  a client that intends to republish/replay shortly isn't judged against a stale `first_seen_at` or
  left without relay.
- Clear tracked codec strings and `conn.pending_relay` when the last role on a connection ends
  mid-session, so a later publish/play on the same connection doesn't inherit stale codec metadata
  or a buffered relay queue.
- Only clear a connection's tracked publish/play role after the bridge confirms the DB deactivation
  actually succeeded, so idle eviction can't reclaim a connection whose role row is still active and
  blocking others.

### Changed

- Bump the `librtmp2` dependency to the crates.io release **0.4.1**, which tracks the exact claimed
  publish-route key independently of `relay_key` and clears `Stream.is_playing` on `publish()`.

## [0.1.5] — 2026-07-15

### Changed

- Bump the `librtmp2` dependency to the crates.io release **0.4.0** (E-RTMP v2 connect negotiation,
  multitrack relay, Enhanced-RTMP init-cache/onMetaData replay, legacy pause/seek).
- Update README protocol notes to match inherited `librtmp2` 0.4.0 behaviour.
- Update the RTMP HTTP E2E test `Frame` initializer for the expanded 0.4.0 `librtmp2::types::Frame`
  shape, including the optional multitrack `track_id`.

## [0.1.4] — 2026-07-13

### Fixed

- Stream delete no longer re-enables publish/play keys when the 30-second wait for active RTMP
  sessions times out; the stream stays disabled (`pending_delete=1`) so operators can retry once
  sessions drop.

### Security

- RTMP publish/play/media callbacks now register the connection for auth tracking before
  authorization runs, so per-IP auth-failure rate limits apply even when `publish` arrives before
  `on_connect` processes the session.
- Auth-failure rate limiting uses a per-connection bucket when the remote IP is not yet known,
  instead of sharing one empty-key bucket across all such sessions.
- `rtmp_media_cb` now fails closed (`unwrap_or(false)`) when the bridge lock is unavailable, instead
  of accepting media frames.
- Auth-failure rate limiting now rejects untracked remote IPs when the per-IP failure map is fully
  saturated, instead of silently allowing further attempts.
- Rate-limited auth-failure buckets are no longer evicted from the failure map, so a saturated map
  cannot reset an IP's lockout window early.

### Changed

- Bump the pinned `librtmp2` dependency to `0.3.1`, pulling in bounded DNS resolution during client
  connect, nonblocking ping/pong handling during publish and poll, server-side connect-setup and
  stale-ping timeouts, and capped DNS worker queue depth. No code changes were needed on this side:
  the connection fields this crate reads off `librtmp2::session::conn::Conn` (`client_fd`,
  `conn_id`, `remote_addr`, `relay_enabled`, `relay_key`, `pending_relay`, `rtt_ms`) are unchanged.

## [0.1.3] — 2026-07-12

### Changed

- Bump the pinned `librtmp2` dependency to `0.3.0`, pulling in a fix for
  `ServerConfig.tls_ca_file`/`ServerConfig.tls_insecure` being silently ignored by
  `lrtmp2_client_create()` — the client previously always verified `rtmps://` peers against only the
  system trust store regardless of those fields. No code changes were needed on this side: the new
  `Transport::connect_tls()` parameters (`ca_file`, `insecure`) are a Rust-only API addition this
  crate doesn't call directly, and the FFI/ABI surface (`tls_ca_file`, `tls_insecure` on
  `ServerConfig`) is unchanged.

## [0.1.2] — 2026-07-10

### Added

- `GET /stat.xsl` — a dark-themed XSLT stylesheet for `/stats-nginx`. The XML response now links it
  via an `<?xml-stylesheet?>` processing instruction, so opening `/stats-nginx?key=<stats_key>`
  directly in a browser renders a readable table instead of raw XML — the same mechanism
  `nginx-rtmp-module`'s classic `stat.xsl` uses, just restyled for dark mode. Layout mirrors the
  classic table: split video (codec/bits-per- second/size/fps) and audio
  (codec/bits-per-second/freq/channels) sub-columns, in/out bytes and bitrate, live/offline state,
  and expandable per-client detail (publisher vs. player, dropped frames) — no extra page chrome,
  just the stats table.

### Fixed

- `/stats-nginx`'s `<meta>` element now always emits both `<video>` and `<audio>` children — as an
  empty self-closing element if that codec wasn't detected (e.g. a video-only publisher). NOALBS's
  `Nginx` provider models `meta` as requiring both children (neither is optional in its Rust
  struct); a `<meta>` with only one of them failed to deserialize there, and NOALBS treated the
  whole stream as unreachable/offline even though it was live. Verified against NOALBS's actual
  `quick_xml` deserialization code.
- `/stats-nginx` now emits stream-level `bw_audio`/`bw_video` and self-closing `active`/`publishing`
  markers, matching real `nginx-rtmp-module` output. Tools that consume nginx-rtmp XML — e.g.
  [NOALBS](https://github.com/NOALBS/nginx-obs-automatic-low-bitrate-switching)'s `Nginx` stream
  server — read `bw_video` for bitrate and stream-level `active` for publish state; without these
  fields they always saw a stalled/offline stream. No API shape change, only additional XML fields.
- `build_nginx_xml()` now emits one `<stream>` element per stream name, with one `<client>` child
  per connected session (publisher and players alike), matching how `nginx-rtmp-module` structures
  its XML. Previously a publisher and each of its players got separate `<stream>` blocks; once a
  viewer connected, its player entry — sharing the same (possibly redacted) stream name — could sort
  after the publisher's and shadow the real bitrate with `bw_video=0` in consumers that pick the
  last matching `<stream>`, such as NOALBS's `Nginx` stream server.
- README's NOALBS example now documents that `/stats-nginx` always redacts the application/stream
  name to `live`/`stream`, and that the NOALBS `Nginx` provider's `application`/`key` config fields
  must be set to those fixed values rather than the real stream name.
- The merged `<stream>` element only carries `<active/>`/`<publishing/>` while a publisher is
  actually live. A leftover player session with no publisher (broadcaster dropped, viewer connection
  not yet torn down) no longer gets marked `<active/>` with `bw_video=0` — NOALBS's `Nginx` provider
  treats "active present + 0 bitrate" as "keep the previous scene", not offline, so the stale marker
  was masking real disconnects.
- Publisher `<video>`/`<audio>` blocks in `/stats-nginx` are now nested inside a `<meta>` element,
  matching `nginx-rtmp-module`'s schema. NOALBS's `Nginx` provider reads codec/resolution info from
  `stream/meta/video` and `stream/meta/audio` for its `source_info()` chat command; without the
  wrapper that data never matched and the command always came back empty.

### Changed

- Bump the pinned `librtmp2` dependency to `0.2.1`, pulling in RTMPS client hardening (bounded TLS
  handshake timeout, write-readiness polling on read retries, EINTR retry in transport polling),
  RTMP Aggregate message support, and the FFI/recv-path security fixes described in `librtmp2`'s own
  changelog. No code changes were needed on this side: the connection fields this crate reads off
  `librtmp2::session::conn::Conn` (`client_fd`, `conn_id`, `remote_addr`, `relay_enabled`,
  `relay_key`, `pending_relay`, `rtt_ms`) are unchanged.

## [0.1.1] — 2026-07-10

### Changed

- Bump the pinned `librtmp2` dependency to `0.2.0`, pulling in RTMPS client hardening (bounded TLS
  handshake timeout, write-readiness polling on read retries, EINTR retry in transport polling),
  RTMP Aggregate message support, and the FFI/recv-path security fixes described in `librtmp2`'s own
  changelog. No code changes were needed on this side: the connection fields this crate reads off
  `librtmp2::session::conn::Conn` (`client_fd`, `conn_id`, `remote_addr`, `relay_enabled`,
  `relay_key`, `pending_relay`, `rtt_ms`) are unchanged.

## [0.1.0] — 2026-07-08

First tagged pre-release. `librtmp2-server` is a Rust crate built on `axum` (HTTP API) and
`rusqlite` (SQLite persistence). The RTMP/E-RTMP protocol implementation is developed separately as
the `librtmp2` crate and plugs into this server through the [`RtmpEventHandler`](src/rtmp_bridge.rs)
trait (`on_connect` / `on_publish` / `on_play` / `on_frame` / `on_close`); the RTMP listener
(`src/server.rs`) drives a real `librtmp2::server::Server` over both plaintext RTMP and RTMPS.

### Added

- RTMP and RTMPS (TLS) listeners, unified onto a single `librtmp2::server::Server` so plaintext and
  TLS clients share one relay — toggled by the operator through the `tls` config block (`enabled`,
  `cert_file`, `key_file`) or the `LRTMP2_TLS_ENABLED` / `LRTMP2_TLS_CERT_FILE` /
  `LRTMP2_TLS_KEY_FILE` environment variables; validated at startup (enabling TLS without both a
  cert and key file is refused with a clear error). Off by default.
- HTTP API with SQLite backend persistence (streams, publishers, players, stats)
- Key-based access control (`publish_key`, `play_key`, `stats_key`), including optional
  operator-supplied custom keys
- JSON and Nginx-compatible XML stats endpoints
- Configuration file support (`.env.example`)
- CLI interface (`./librtmp2-server`) for quick starts
- Docker image (`rust:1-alpine` → `alpine:latest` multi-stage build)
- Unit tests covering config, db, HTTP API, keygen, rate limiting, and the RTMP bridge

### Changed

- Standardized the config file name on `.env` (was `config.env`); the example template is now
  `.env.example`. The server loads `.env` by default, and the Docker image starts without an
  explicit `-c` path.

### Fixed

- Avoid redundant `on_connect` re-registration on every publish/play callback for an
  already-registered connection
- Register the client's `remote_addr` inside publish/play callbacks during `poll()` so per-IP auth
  failure tracking applies before the first publish/play attempt, closing a rate-limit bypass race

### Security

- Input validation and rate limiting for HTTP requests
- Secure configuration handling with environment variables
- Constant-time Bearer token comparison
- Weak/placeholder API token rejection
- Per-key connection caps for RTMP publish/play (the RTMP auth path itself is not rate-limited, so
  operator-supplied custom keys have an enforced minimum length to resist brute-forcing)

### Documentation

- `README.md` updated for the Rust build/run/architecture

### Planned

- REST API enhancements for server management

[Unreleased]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.11.0...HEAD
[0.11.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.9.2...v0.10.0
[0.9.2]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.9.1...v0.9.2
[0.9.1]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.8.3...v0.9.0
[0.8.3]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.9...v0.7.0
[0.6.9]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.8...v0.6.9
[0.6.8]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.7...v0.6.8
[0.6.7]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.6...v0.6.7
[0.6.6]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.5...v0.6.6
[0.6.5]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.4...v0.6.5
[0.6.4]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.3...v0.6.4
[0.6.3]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.4.3...v0.5.0
[0.4.3]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.9...v0.2.0
[0.1.9]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.8...v0.1.9
[0.1.8]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/OpenRTMP/librtmp2-server/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/OpenRTMP/librtmp2-server/releases/tag/v0.1.0
