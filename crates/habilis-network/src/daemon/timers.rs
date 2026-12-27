//! Time-driven housekeeping ticks with no subsystem of their own: the
//! warn-only resident-memory leak check and the state-file liveness
//! heartbeat. The `Alive`/sweep heartbeat ticks live in
//! `lifecycle::heartbeat`; the gossip healer in `gossip::heal`.

use crate::daemon::state::{CollectionSizes, Latch};
use std::time::Duration;
#[cfg(feature = "host")]
use std::time::SystemTime;

use iroh::Endpoint;
use iroh_gossip::net::Gossip;

use super::state::{
    EventLoopState, GossipMsgs, IdleCounters, SocketBytes, WireOut, by_arrival, by_class,
    by_variant, gossip_msgs_delta, socket_delta,
};
use crate::gossip::event::{NodeEvent, NodeSink};
use crate::util::clock::{Instant, millis_saturating};
#[cfg(feature = "host")]
use crate::util::folder_walk;
use crate::util::{resident_memory, tuning, unix_secs};
#[cfg(feature = "host")]
use tokio::task;

use crate::gossip::PathSummary;
use crate::net;
/// The warn-only resident-memory leak check, run on the slow (1-minute)
/// housekeeping tick (see `run`'s `intervals.prune`). Kept on this tick now
/// that rate-limiter pruning — its original co-tenant — is gone.
pub(crate) fn tick_prune(state: &mut EventLoopState, sink: &dyn NodeSink) {
    warn_on_high_resident_memory(state, sink, tuning::RESIDENT_MEMORY_WARN_MB);
    let evicted = state.reassembly.sweep_stale(Instant::now());
    if evicted > 0 {
        // A reaped group means a transfer stalled past the TTL — the body is
        // gone for good (a chat surfaces nothing; an RPC ends as its waiter's
        // timeout), so make the loss loud.
        tracing::warn!(
            target: "habilis_network::gossip",
            evicted,
            "stale partial shard groups evicted from the reassembly store"
        );
    }
}

/// Writes the state file, and makes each file of the run again when it is gone and sets its access time: a
/// cleaner of the temporary folder deletes a file that nobody touches.
pub(crate) fn keep_files(state: &mut EventLoopState) {
    state.write_peer_count();
    #[cfg(feature = "host")]
    if let Some(folder) = state.keep_fresh.refresh(SystemTime::now()) {
        // A walk reads the folder and touches each file: blocking calls, kept off the runtime.
        drop(task::spawn_blocking(move || {
            folder_walk::touch_files_under(&folder);
        }));
    }
}

/// Re-asserts `peer_count` + `last_updated` into the state
/// file so external readers can treat a fresh `last_updated` as
/// liveness. No-op without `--state-file`.
///
/// Also logs a neighbor census: `meshed` yet zero peer links while the
/// roster is non-empty is the silent-partition signature, surfaced at
/// `warn` for post-freeze diagnosis. It classifies each live peer link
/// `direct`/`relay`/`mixed` (see [`crate::net::conn_path`]) at every log level, and
/// the reading refreshes the routing state of the link: this periodic reading is the
/// representative one (post hole-punch upgrade), unlike the `NeighborUp`
/// snapshot which skews `relay`. At `debug` it also logs the census of the paths.
///
/// Takes `&mut` because it also drains [`IdleCounters`]
/// onto the census line — this tick is the reporting interval for them.
pub(crate) async fn tick_state_refresh(
    state: &mut EventLoopState,
    endpoint: &Endpoint,
    gossip: &Gossip,
) {
    keep_files(state);
    let roster_len = state.peers.len();
    let link_len = state.linked_endpoints.len();

    // Drained on every path, so that a
    // counter that survived one census would fold that interval's work into
    // the next line's delta and read as a spike that never happened.
    // `wakeups` is bumped *after* each arm body, so this iteration's own bump
    // lands in the next interval — and the previous census's bump landed in
    // this one. The two cancel: a line's `wakeups` still equals the sum of its
    // own arm columns. Do not "correct" it by adding one here; that
    // double-counts the census iteration and inflates the total every interval.
    let reading = state.idle.take();
    let (socket, gossip_msgs) = read_deltas(state, endpoint, gossip);
    let idle = reading.loop_arms;
    let ext = idle.ext;
    let cpu = reading.cpu.unwrap_or_default();
    let links = state.direct_counts();

    // A silent partition warns, and the census reading below still comes: the interval of a
    // partition is the one that a reader of the time series wants most.
    if state.silent_partition_due(roster_len, Instant::now()) {
        warn_silent_partition(state, roster_len, link_len);
    }

    // Always-on census reading: the cheap counts only (no `remote_info`
    // round-trips), at `info` so the file sink carries a per-tick
    // roster/link time series — the flap rate read directly, not
    // inferred from counting NeighborUp/Down lines. `peak_resident_memory_mb`
    // rides the same line as the leak gauge: peak resident memory is monotonic,
    // so a churn-proportional leak reads as a rising slope right next to the
    // flap counts — no external `ps` sampler needed (0 if it is unreadable on
    // this platform).
    //
    // The `idle_*` fields ride here rather than on lines of their own because
    // this one already fires on a fixed cadence at `info` under a pinned
    // target, so it survives a release build (base level `error`) with no
    // `RUST_LOG` surgery — and the arms being counted fire up to 150×/min,
    // which is far too often to afford a line each. Deltas, not totals: a
    // reader needs no arithmetic, and a rotated log cannot corrupt the series.
    let meshed = state.overlay.is_meshed();
    let relay_transport = state.relay_transport.relay_allowed();
    let direct_units = state.webrtc_admission.direct_units();
    let over_ceiling = state.webrtc_admission.over_ceiling();
    tracing::info!(
        target: "habilis_network::lifecycle",
        roster_len,
        link_len,
        meshed,
        relay_transport,
        links_direct = links.direct,
        links_relay_only = links.relay_only,
        links_pending = links.pending,
        peak_resident_memory_mb = resident_memory::peak_resident_memory_mb().unwrap_or(0),
        direct_units,
        over_ceiling,
        idle_wakeups = idle.wakeups,
        idle_prune = idle.prune,
        idle_alive = idle.alive,
        idle_sweep = idle.sweep,
        idle_heal = idle.heal,
        idle_reclaim = idle.reclaim,
        idle_backfill = idle.backfill,
        idle_state_refresh = idle.state_refresh,
        idle_linkstate = idle.linkstate,
        idle_seed_built = idle.seed_built,
        idle_external = ext.total(),
        idle_ext_gossip_rx = ext.gossip_rx,
        idle_ext_neighbor_up = ext.neighbor_up,
        idle_ext_neighbor_down = ext.neighbor_down,
        idle_ext_lagged = ext.lagged,
        idle_ext_gossip_end = ext.gossip_end,
        idle_ext_unicast = ext.unicast,
        idle_ext_chunk = ext.chunk,
        idle_ext_path_rx = ext.path_rx,
        idle_ext_relay_refused = ext.relay_refused,
        idle_ext_address = ext.address,
        idle_ext_direct_rx = ext.direct_rx,
        idle_ext_rung_change = ext.rung_change,
        idle_ext_rung_report = ext.rung_report,
        idle_ext_probe_verdict = ext.probe_verdict,
        idle_ext_holder_ask = ext.holder_ask,
        idle_ext_ipc = ext.ipc,
        idle_ext_http = ext.http,
        idle_ext_session = ext.session,
        idle_ext_deadlines = ext.deadlines,
        idle_ext_other = ext.other,
        // Off the loop: their own tasks, so they are not in `idle_wakeups`.
        idle_ppid = reading.ppid,
        idle_sampler = reading.sampler,
        // Process CPU time of the interval, user and system together; 0 where it is unreadable.
        cpu_ms = millis_saturating(cpu),
        idle_duplicates = idle.duplicates,
        idle_fresh = idle.fresh,
        idle_broadcasts = idle.broadcasts,
        "mesh census"
    );
    let join_phase = in_join_phase(state.joined_at, unix_secs::UnixSecs::now());
    log_wire_census(&idle, &reading.wire_out, socket, &gossip_msgs, join_phase);

    // The per-peer classification is read at every level, because the reading moves the routing (see
    // `observe_path`): the debug lines below are the only thing that the level gates. Each `conn_path` is a
    // `remote_info` actor round-trip, paid once for each linked peer at each interval.
    let (mut direct, mut relay, mut other) = (0usize, 0usize, 0usize);
    let linked: Vec<_> = state.linked_endpoints.iter().copied().collect();
    for peer_id in linked {
        let (connection, relay_url) = net::conn_path(endpoint, peer_id).await;
        match connection {
            PathSummary::Direct => direct += 1,
            PathSummary::Relay => relay += 1,
            PathSummary::Mixed | PathSummary::Unknown => other += 1,
        }
        // A link that was relayed at `NeighborUp` and has since punched a
        // direct path: refresh the reading the roster and lanes consult.
        state.observe_path(peer_id, connection);
        tracing::debug!(
            target: "habilis_network::lifecycle",
            endpoint_id = %peer_id,
            connection = connection.label(),
            relay = relay_url.as_ref().map_or("-", |url| url.as_str()),
            "peer conn path"
        );
    }
    tracing::debug!(
        target: "habilis_network::lifecycle",
        roster_len,
        link_len,
        meshed,
        direct,
        relay,
        other,
        "neighbor census"
    );
}

/// Log a maintenance timer's interval fidelity and advance both its
/// monotonic and wall-clock anchors; returns `(mono_gap, wall_gap)` for
/// the heal arm, which drives the resume-edge re-bootstrap off them.
///
/// Two stall signatures are surfaced at `warn` (the prime suspects for
/// a silent mesh collapse): a monotonic gap far over `expected` (the
/// process was throttled), and a wall-vs-monotonic divergence far over
/// `expected` (the process was *suspended* — macOS sleep freezes the
/// monotonic clock in lockstep, so only the wall clock reveals it).
pub(crate) fn note_tick_gap(
    timer: &'static str,
    last: &mut Instant,
    last_wall: &mut unix_secs::UnixSecs,
    expected: Duration,
) -> (Duration, Duration) {
    let now = Instant::now();
    let mono_gap = now.duration_since(*last);
    *last = now;

    let now_wall = unix_secs::UnixSecs::now();
    let wall_gap = now_wall.since(*last_wall);
    *last_wall = now_wall;

    let mono_gap_ms = millis_saturating(mono_gap);
    let wall_gap_ms = millis_saturating(wall_gap);
    let expected_ms = millis_saturating(expected);
    let throttled = mono_gap > expected.saturating_mul(2);
    let suspended = wall_gap.saturating_sub(mono_gap) > expected.saturating_mul(2);
    if throttled || suspended {
        tracing::warn!(
            target: "habilis_network::lifecycle",
            timer,
            mono_gap_ms,
            wall_gap_ms,
            expected_ms,
            suspected = if suspended { "freeze/sleep" } else { "throttle" },
            "maintenance timer stalled"
        );
    } else {
        tracing::debug!(
            target: "habilis_network::lifecycle",
            timer,
            mono_gap_ms,
            wall_gap_ms,
            expected_ms,
            "maintenance tick"
        );
    }
    (mono_gap, wall_gap)
}

/// How long after the join a node is in its join phase, the time of its backfill.
const JOIN_PHASE: Duration = Duration::from_mins(5);

/// Whether a node that joined at `joined_at` is still in its join phase at `now`.
fn in_join_phase(joined_at: unix_secs::UnixSecs, now: unix_secs::UnixSecs) -> bool {
    now.since(joined_at) < JOIN_PHASE
}

/// What the socket and the gossip actor of this loop moved since the last census.
fn read_deltas(
    state: &mut EventLoopState,
    endpoint: &Endpoint,
    gossip: &Gossip,
) -> (SocketBytes, GossipMsgs) {
    let idle = &mut state.idle;
    (
        socket_delta(&mut idle.socket_mark, endpoint),
        gossip_msgs_delta(&mut idle.gossip_msgs_mark, gossip.metrics()),
    )
}

fn warn_silent_partition(state: &EventLoopState, roster_len: usize, link_len: usize) {
    tracing::warn!(
        target: "habilis_network::lifecycle",
        roster_len,
        link_len,
        meshed = state.overlay.is_meshed(),
        "neighbor census: silent partition (meshed but zero peer links)"
    );
}

/// The size of each long-lived collection, on a line of their own, once per call (the 1-minute
/// tick). The keys are `col_<name>` and `col_<name>_bytes`.
pub(crate) fn tick_collection_census(state: &EventLoopState) {
    let sizes = CollectionSizes::read(state);
    tracing::info!(
        target: "habilis_network::lifecycle",
        col_seen = sizes.seen,
        col_known_endpoints = sizes.known_endpoints,
        col_quiet = sizes.quiet,
        col_left_keys = sizes.left_keys,
        col_proofs = sizes.proofs,
        col_proofs_refused = sizes.proofs_refused,
        col_proofs_ties_refused = sizes.proofs_ties_refused,
        col_proofs_answers_refused = sizes.proofs_answers_refused,
        col_proofs_bound_refused = sizes.proofs_bound_refused,
        col_proofs_gate_refused = sizes.proofs_gate_refused,
        col_reassembled_groups = sizes.reassembled_groups,
        col_pending_outbound = sizes.pending_outbound,
        col_reassembly = sizes.reassembly,
        col_reassembly_bytes = sizes.reassembly_bytes,
        col_shard_cache = sizes.shard_cache,
        col_shard_cache_bytes = sizes.shard_cache_bytes,
        col_peers = sizes.peers,
        col_last_seen = sizes.last_seen,
        col_peer_endpoints = sizes.peer_endpoints,
        col_quiet_since = sizes.quiet_since,
        col_surfaced = sizes.surfaced,
        col_direct = sizes.direct,
        col_linked_endpoints = sizes.linked_endpoints,
        col_graft_backoff = sizes.graft_backoff,
        col_refused_endpoints = sizes.refused_endpoints,
        col_seal_keys = sizes.seal_keys,
        col_pending_seal_keys = sizes.pending_seal_keys,
        col_orphaned_endpoints = sizes.orphaned_endpoints,
        "collection census"
    );
}

/// The wire bytes of the interval by kind of frame, on a line of their own: the census line is at
/// the limit of one function, and a reader of that line takes the last line that names it.
/// `idle_bin_*` are frames received (first sightings and repeats), `idle_bout*` frames handed to the
/// transport. The wire total less the body total is the cost of the envelope.
fn log_wire_census(
    idle: &IdleCounters,
    sent: &WireOut,
    socket: SocketBytes,
    msgs: &GossipMsgs,
    join_phase: bool,
) {
    tracing::info!(
        target: "habilis_network::lifecycle",
        idle_join_phase = join_phase,
        idle_offers = idle.offers,
        idle_tick_offers = idle.tick_offers,
        idle_bin_fresh = %by_class(&idle.wire_in.fresh),
        idle_bin_dup = %by_class(&idle.wire_in.dup),
        idle_bin_dup_path = %by_arrival(&idle.wire_in.dup_by_arrival),
        idle_bin_cdup = %by_class(&idle.wire_in.cdup),
        idle_bin_tags = %idle.wire_in.tags.top(),
        idle_bout = %by_class(&sent.bytes),
        idle_bout_tags = %sent.tags.top(),
        idle_wire_in = idle.wire_in.wire,
        idle_body_in = idle.wire_in.body,
        idle_frames_in = idle.wire_in.frames,
        idle_wire_out = sent.wire,
        idle_body_out = sent.body,
        idle_frames_out = sent.frames,
        // What the iroh socket moved: the UDP payload of all of QUIC, and the IP and UDP headers of the
        // received datagrams, which only the host sees. The first census of a process covers the time
        // since its endpoint started.
        idle_net_send_ip = socket.send_ip,
        idle_net_send_relay = socket.send_relay,
        idle_net_recv_ip = socket.recv_ip,
        idle_net_recv_relay = socket.recv_relay,
        idle_net_recv_custom = socket.recv_custom,
        idle_net_recv_dgrams = socket.recv_datagrams,
        idle_net_hdr_in = socket.header_bytes_in(),
        // Paths opened and closed by kind, and the custom paths made: a registered custom path can be
        // probed and kept alive, so these say whether the mesh has any.
        idle_net_paths_custom = socket.paths_custom,
        idle_net_ip_added = socket.ip_paths_added,
        idle_net_ip_removed = socket.ip_paths_removed,
        idle_net_relay_added = socket.relay_paths_added,
        idle_net_relay_removed = socket.relay_paths_removed,
        idle_net_custom_added = socket.custom_paths_added,
        idle_net_custom_removed = socket.custom_paths_removed,
        // The messages of the iroh-gossip protocol, by variant: the number and the bytes of what the
        // actor wrote and read, with the 4 bytes of length prefix of each. `gossip` carries our
        // frames; the others are the membership and the control of the broadcast layer.
        idle_gm_nout = %by_variant(&msgs.sent),
        idle_gm_bout = %by_variant(&msgs.sent_bytes),
        idle_gm_nin = %by_variant(&msgs.recv),
        idle_gm_bin = %by_variant(&msgs.recv_bytes),
        idle_gm_ctrl_out = msgs.ctrl_out,
        idle_gm_data_out = msgs.data_out,
        idle_gm_ctrl_in = msgs.ctrl_in,
        idle_gm_data_in = msgs.data_in,
        "wire census"
    );
}

/// One-shot leak-visibility signal: if resident memory has crossed
/// `threshold_mb` (`consts::RESIDENT_MEMORY_WARN_MB`), emit a `warn` (file sink)
/// plus a JSON `info` event (`--output json` stream) exactly once. Warn-only —
/// never exits or alters behavior; the distributed soak that crashed a host had
/// no such in-process signal. `threshold_mb` is passed in (not read here) so the
/// threshold stays a single source of truth and the latch is unit-testable.
fn warn_on_high_resident_memory(
    state: &mut EventLoopState,
    sink: &dyn NodeSink,
    threshold_mb: u64,
) {
    if threshold_mb == 0 || state.latches.contains(&Latch::ResidentMemoryWarned) {
        return;
    }
    let Some(resident_bytes) = resident_memory::peak_resident_memory_bytes() else {
        return;
    };
    let resident_mb = resident_bytes / (1024 * 1024);
    if resident_mb >= threshold_mb {
        state.latches.insert(Latch::ResidentMemoryWarned);
        tracing::warn!(
            target: "habilis_network::lifecycle",
            resident_mb,
            threshold_mb,
            "resident memory crossed the warn threshold (possible leak); not exiting — see consts::RESIDENT_MEMORY_WARN_MB"
        );
        sink.emit(NodeEvent::Info(format!(
            "resident memory {resident_mb} MiB crossed warn threshold {threshold_mb} MiB (possible memory leak)"
        )));
    }
}

#[cfg(test)]
mod tests {
    use crate::daemon::state::{Latch, Overlay};
    use crate::testing;
    use crate::util::unix_secs::UnixSecs;

    use crate::gossip::event::CountingSink;

    /// A silent partition warns, and the census reading still comes with it: the interval of a
    /// partition is the one that a reader of the time series wants most, and its counters are
    /// drained in the same tick whether the line comes or not.
    #[cfg(feature = "multihop")]
    #[test]
    fn a_silent_partition_still_emits_the_census_reading() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::util::clock::Instant;
            use crate::util::tuning;
            use iroh::endpoint::presets;
            use iroh_gossip::net::Gossip;
            // The logs of this thread only: the partition warns, which the guard of the binary would fail.
            let (captured, _scoped) = testing::LogCapture::start(tracing::Level::INFO);
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .bind()
                .await
                .expect("bind a local endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let mut state = testing::fresh_state();
            state.overlay = Overlay::Meshed;
            state.peers.insert(testing::test_key("somebody"));
            let long_ago = Instant::now()
                .checked_sub(tuning::silent_partition_after() * 2)
                .expect("the clock runs for longer than a heal");
            state.start_zero_links_gap_at(long_ago);
            assert!(
                state.silent_partition_due(state.peers.len(), Instant::now()),
                "the premise: the gap outlasted a heal"
            );

            super::tick_state_refresh(&mut state, &endpoint, &gossip).await;

            let logs = captured.text();
            endpoint.close().await;
            assert!(logs.contains("silent partition"), "the warning: {logs}");
            assert!(
                logs.contains("mesh census"),
                "the census reading comes with the warning: {logs}"
            );
        });
    }

    /// The state refresh keeps the files of the run fresh: a cleaner of old temp files deletes a file whose times
    /// are all 3 days old, and a live run reads its member key only at its start. The first tick also walks the chunk
    /// folder, on a blocking task, so the test waits for the chunk.
    #[cfg(feature = "host")]
    #[test]
    fn the_state_refresh_tick_moves_the_access_time_of_a_kept_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::keep_fresh::KeepFresh;
            use iroh::endpoint::presets;
            use iroh_gossip::net::Gossip;
            use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};
            use std::path::{Path, PathBuf};
            use std::time::{Duration, SystemTime};
            use std::{env, fs, process};
            use tokio::time;
            /// The folder of the test, removed when the test ends, also when an `expect` fails.
            struct TestFolder(PathBuf);
            impl Drop for TestFolder {
                fn drop(&mut self) {
                    drop(fs::remove_dir_all(&self.0));
                }
            }
            let (_captured, _scoped) = testing::LogCapture::start(tracing::Level::ERROR);
            let dir = env::temp_dir().join(format!("tick-keep-fresh-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a temp dir");
            let _folder = TestFolder(dir.clone());
            let state_path = dir.join("nick.state.json");
            let key = state_path.with_extension("key");
            fs::write(&key, b"x").expect("a member key file");
            let chunks = dir.join("nick.chunks");
            let chunk = chunks.join("chunks").join("ab").join("abcd");
            fs::create_dir_all(chunk.parent().expect("a shard")).expect("a shard folder");
            fs::write(&chunk, b"x").expect("a chunk");
            let four_days_ago: i64 = i64::try_from(
                (SystemTime::now() - Duration::from_hours(96))
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .expect("after the epoch")
                    .as_secs(),
            )
            .expect("a time that fits");
            let old = Timestamps {
                last_access: Timespec {
                    tv_sec: four_days_ago,
                    tv_nsec: 0,
                },
                last_modification: Timespec {
                    tv_sec: four_days_ago,
                    tv_nsec: 0,
                },
            };
            utimensat(CWD, &key, &old, AtFlags::empty()).expect("a backdate");
            utimensat(CWD, &chunk, &old, AtFlags::empty()).expect("a backdate");
            let modified: SystemTime = fs::metadata(&key)
                .and_then(|meta| meta.modified())
                .expect("a modification time");
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .bind()
                .await
                .expect("bind a local endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let mut state = testing::fresh_state();
            state.keep_fresh = KeepFresh::new(None, None, Some(&state_path), Some(chunks));

            super::tick_state_refresh(&mut state, &endpoint, &gossip).await;

            endpoint.close().await;
            let age_of = |path: &Path| -> Duration {
                let accessed: SystemTime = fs::metadata(path)
                    .and_then(|meta| meta.accessed())
                    .expect("an access time");
                SystemTime::now()
                    .duration_since(accessed)
                    .unwrap_or(Duration::ZERO)
            };
            let deadline = time::Instant::now() + Duration::from_secs(5);
            while age_of(&chunk) > Duration::from_mins(1) && time::Instant::now() < deadline {
                time::sleep(Duration::from_millis(20)).await;
            }
            let chunk_age = age_of(&chunk);
            let meta = fs::metadata(&key).expect("the key file");
            assert!(
                chunk_age < Duration::from_mins(1),
                "the first tick left the chunk {chunk_age:?} old: the walk of the chunk folder did not run"
            );
            let accessed: SystemTime = meta.accessed().expect("an access time");
            let age: Duration = SystemTime::now()
                .duration_since(accessed)
                .unwrap_or(Duration::ZERO);
            assert!(
                age < Duration::from_mins(1),
                "one tick left the access time of the member key {age:?} old: the cleaner deletes it"
            );
            assert_eq!(
                meta.modified().expect("a modification time"),
                modified,
                "the tick keeps the modification time"
            );
        });
    }

    /// An endpoint on the loopback, with no relay, that accepts `alpn`.
    async fn loopback_endpoint(alpn: &[u8]) -> iroh::Endpoint {
        use iroh::endpoint::presets;
        let builder =
            iroh::Endpoint::builder(presets::Minimal).relay_mode(iroh::RelayMode::Disabled);
        let builder = builder.alpns(vec![alpn.to_vec()]);
        builder.bind().await.expect("bind a loopback endpoint")
    }

    /// The reading of the path of a linked peer feeds the routing, not the log: a link that was relayed at `NeighborUp` and
    /// punched a direct path since is read as direct by the census tick, whether or not the DEBUG census is on.
    #[test]
    fn the_census_tick_refreshes_the_direct_reading_with_debug_logs_off() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::state::DirectState;
            use iroh_gossip::net::Gossip;
            const ALPN: &[u8] = b"habilis-test/census";
            // Only errors are captured: DEBUG is off for the target of the census.
            let (_captured, _scoped) = testing::LogCapture::start(tracing::Level::ERROR);
            let ours = loopback_endpoint(ALPN).await;
            let theirs = loopback_endpoint(ALPN).await;
            let accepting = theirs.clone();
            let accepted = tokio::spawn(async move {
                let incoming = accepting.accept().await.expect("an incoming connection");
                let connection = incoming.await.expect("accepted");
                connection.closed().await;
            });
            let connection = ours
                .connect(theirs.addr(), ALPN)
                .await
                .expect("connect over loopback");
            let gossip = Gossip::builder().spawn(ours.clone());
            let mut state = testing::fresh_state();
            state.linked_endpoints.insert(theirs.id());

            super::tick_state_refresh(&mut state, &ours, &gossip).await;

            let read = state.direct.get(&theirs.id()).copied();
            connection.close(0u8.into(), b"done");
            accepted.abort();
            ours.close().await;
            theirs.close().await;
            assert_eq!(
                read,
                Some(DirectState::Direct),
                "the census tick did not read the direct path of a linked peer with the debug logs off"
            );
        });
    }

    /// The join phase is the first 5 minutes after the join, and the census says so.
    #[test]
    fn the_join_phase_lasts_5_minutes() {
        let joined = UnixSecs::from_secs(1_700_000_000);
        let at = |secs: i64| UnixSecs::from_secs(1_700_000_000 + secs);
        assert!(super::in_join_phase(joined, at(0)), "at the join");
        assert!(
            super::in_join_phase(joined, at(299)),
            "just before 5 minutes"
        );
        assert!(!super::in_join_phase(joined, at(300)), "at 5 minutes");
        assert!(!super::in_join_phase(joined, at(3_600)), "an hour later");
    }

    // The warn-only resident-memory leak signal: a threshold the live process
    // already exceeds (1 MiB) must fire exactly once and latch, never exit or
    // mutate anything else. A `0` threshold disables it entirely.
    #[test]
    fn resident_memory_warn_fires_once_then_latches() {
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "resident memory crossed the warn threshold",
        );
        let sink = CountingSink::new();
        let mut state = testing::fresh_state();

        // Real resident memory is tens of MiB ≫ 1, so this crosses immediately.
        super::warn_on_high_resident_memory(&mut state, &sink, 1);
        assert!(
            state.latches.contains(&Latch::ResidentMemoryWarned),
            "first crossing latches the warn"
        );
        assert_eq!(sink.count(), 1, "an info event is emitted on the crossing");

        // Second tick: latched, so no second event (no per-tick spam).
        super::warn_on_high_resident_memory(&mut state, &sink, 1);
        assert_eq!(sink.count(), 1, "warn fires exactly once per process");
    }

    #[test]
    fn resident_memory_warn_disabled_by_zero_threshold() {
        let _guard = ::habilis_network_test_tracing::init();
        let sink = CountingSink::new();
        let mut state = testing::fresh_state();
        super::warn_on_high_resident_memory(&mut state, &sink, 0);
        assert!(
            !state.latches.contains(&Latch::ResidentMemoryWarned),
            "threshold 0 disables the warn"
        );
        assert_eq!(sink.count(), 0, "no event when disabled");
    }
}
