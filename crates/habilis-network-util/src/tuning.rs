//! Behavioural knobs. Changing these affects timing, capacity, and
//! policy but never the on-the-wire format — the size cap belongs in
//! `protocol::messages` (`MAX_MESSAGE_SIZE`).
//!
//! **The split with `crate::consts` is by who may change a value.** A `pub
//! const` here is fixed at build time; a `pub fn` reads the process [`Tuning`]
//! and so honours a CLI override. `crate::consts` keeps only what every member
//! of a mesh must agree on bit-for-bit — the wire contracts.

use std::time::Duration;

use std::sync;
/// How many completed shard groups are remembered, so that a group is surfaced once. A group
/// that a repeat of its shards would re-complete is not surfaced again. It stays 1000 as the
/// count of groups a member keeps.
pub const REASSEMBLED_GROUPS_CAP: usize = 1000;

/// How many recently-seen message ids are retained for duplicate suppression. Shard frames are
/// not in this set: the reassembly store dedups their slots. It stays 2000, twice the 1000 that
/// it was derived from, so the dedup window of a busy room is the same as before.
pub const SEEN_IDS_CAP: usize = 2000;

/// How many outbound frames are buffered while the node has no gossip link
/// yet (sent before the first `NeighborUp`). Flushed in order once connected;
/// oldest dropped past this cap so a node that spams while offline can't grow
/// memory unbounded. Sized in **frames** (≤ `MAX_MESSAGE_SIZE` each, so ~4 `MiB`
/// worst case): with the shard-count cap gone, a multipart body needs one
/// slot per shard and is admitted all-or-nothing, so this also bounds the
/// largest body sendable before the mesh forms (~3.7 MB) — bigger ones are
/// refused with a retry-after-connect error rather than half-buffered.
pub const PENDING_OUTBOUND_CAP: usize = 1024;

/// How many distinct peer endpoint ids we remember for the
/// rendezvous-independent re-bridge (`gossip::heal::rebridge_known`).
/// Survives `NeighborDown` (unlike `linked_endpoints`) so a node that
/// lost every link can still re-dial peers directly when the
/// rendezvous/relay is the bottleneck. Bounded FIFO (oldest evicted)
/// so long-lived meshes with churn can't grow it unbounded; sized well
/// above a typical mesh so recent peers are always retained.
pub const KNOWN_ENDPOINTS_CAP: usize = 64;

/// Backfill: how often a node runs its backfill check, which asks peers for the slices it lacks
/// after a partition or a sleep. A returning peer recovers within a couple of cycles, and a
/// steady mesh pays one small check per interval. The CLI sets it with `--backfill-interval-secs`,
/// so the backfill tests reconcile in seconds. Clamped to `>= 1 s`.
pub const BACKFILL_INTERVAL: Duration = Duration::from_secs(10);

/// How long a slice pull waits for its answer. A pull that the holder does not answer in this time is
/// dropped, and the asker pulls again at its next tick.
pub const DIGEST_PULL_TTL: Duration = Duration::from_secs(5);

/// The live value, after any CLI override of [`BACKFILL_INTERVAL`].
///
/// # Examples
///
/// The backfill interval is always positive.
///
/// ```
/// use habilis_network_util::tuning::backfill_interval;
/// use std::time::Duration;
///
/// assert!(backfill_interval() > Duration::ZERO);
/// ```
#[must_use]
pub fn backfill_interval() -> Duration {
    current().backfill_interval.max(Duration::from_secs(1))
}

/// How often a node re-broadcasts its relay **link-state** vector (its own
/// measured links) so every peer keeps a fresh routing graph. Steady-state cost
/// is one small message per interval. A change of the links (a link that comes up
/// or goes, a hop that becomes stuck) sends a vector between two ticks, paced by
/// [`EARLY_VECTOR_GAP`].
pub const LINKSTATE_INTERVAL: Duration = Duration::from_secs(15);

/// The least time between two link vectors that a change of the links sends. Each is a
/// broadcast to the whole mesh, and a gossip view that shuffles makes links flap: a change
/// inside the gap goes out at its end, with the set as it stands then.
pub const EARLY_VECTOR_GAP: Duration = Duration::from_secs(1);

/// How long a peer's link-vector stays in the routing graph without a newer one,
/// and how old a vector may be when it arrives. Three missed advertisements: a
/// peer that crashed, or left without a word, then leaves no edge behind.
///
/// The trade: a node that is degraded, or whose loop missed ticks under load, is
/// dropped by every peer and its routes go until its next vector (it comes back
/// with that vector). That costs a backup path for up to one interval. A longer
/// age keeps a crashed peer's routes longer instead. A peer's clock more than
/// this behind ours, or more than ten minutes ahead of it (`MAX_CLOCK_AHEAD` of the multihop
/// transport), has its vectors refused, because a vector's `seq` is the sender's wall-clock time in
/// milliseconds.
pub const LINKSTATE_MAX_AGE: Duration = LINKSTATE_INTERVAL.saturating_mul(3);

/// How long a next hop's underlay may stay on the relay, refused by the relay
/// gate, before the hop stops being advertised as a link. A connection starts on
/// the relay until a direct path opens, so the deadline must outlast a normal
/// hole punch.
pub const MULTIHOP_RELAY_STUCK: Duration = Duration::from_secs(20);

/// Capacity of a `habilis-network`'s `Node`'s inbound push channel
/// (`DriverMode::InProcess::msg_tx`). Bounded so a slow consumer never
/// backpressures the gossip/membership loop; under sustained lag the oldest
/// buffered messages are dropped and the consumer observes `RecvError::Lagged`.
pub const NODE_INBOUND_CAP: usize = 1024;

/// Depth of the typed session-request channel a `habilis-network`'s `Node`'s
/// driver drains. Pure backpressure: every request carries its own `oneshot`
/// reply, so one caller has at most one in flight — the queue only grows when
/// several tasks share a session.
pub const SESSION_REQUEST_CAP: usize = 64;

/// Soft resident-memory threshold (`MiB`) above which the daemon emits a
/// one-shot `warn` (log + JSON `info` event) on its slow prune tick — the
/// in-process leak-visibility signal the distributed soak lacked. **Warn-only**:
/// it never exits; host safety is the deployment runbook's OS resource caps.
/// Well above a healthy node's tens of `MiB`; `0` disables it.
pub const RESIDENT_MEMORY_WARN_MB: u64 = 1024;

/// How often an idle daemon broadcasts a `Presence::Alive` keepalive.
/// Active broadcasters never emit one — any own-signed undirected live broadcast resets the
/// keepalive deadline, so chatty meshes pay zero heartbeat cost.
pub const ALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// How long a link vector waits for the endpoint proof of its signer. The next vector of the
/// signer comes one `LINKSTATE_INTERVAL` on and finds the proof or parks again, so a vector older
/// than two of those intervals is of no use, and its slot goes to another signer.
pub const PARKED_LINK_STATE_TTL: Duration = LINKSTATE_INTERVAL.saturating_mul(2);

/// The least time between two `PeerInfo` refreshes of a node. No frame repairs a
/// `PeerInfo` that a member missed; only the flood of its sender does. The refresh
/// sends it again, so a lost one is back within one period.
pub const PEERINFO_REFRESH_MIN: Duration = Duration::from_mins(5);

/// The refresh period grows with the roster by this much per live member. The caller never
/// shortens the period, so the whole mesh sends at most 1 refresh per this span, however many
/// members it holds.
pub const PEERINFO_REFRESH_PER_PEER: Duration = Duration::from_secs(5);

/// The time after the last `PeerInfo` flood at which a node floods it again, for a roster of
/// `members` live members (itself included). It is the larger of two spans: the tuning value of
/// [`PEERINFO_REFRESH_MIN`], and the tuning value of [`PEERINFO_REFRESH_PER_PEER`] times
/// `members`. The caller lengthens the value by a random factor of 1.0 to 1.5, so that the members
/// do not flood together.
///
/// # Examples
///
/// A small roster refreshes at the least period.
///
/// ```
/// use habilis_network_util::tuning::{PEERINFO_REFRESH_MIN, peerinfo_refresh_period};
///
/// assert_eq!(peerinfo_refresh_period(3), PEERINFO_REFRESH_MIN);
/// ```
#[must_use]
pub fn peerinfo_refresh_period(members: usize) -> Duration {
    let tuning = current();
    let grown = tuning
        .peerinfo_refresh_per_peer
        .saturating_mul(u32::try_from(members).unwrap_or(u32::MAX));
    tuning.peerinfo_refresh_min.max(grown)
}

/// How long a peer can go unheard before the sweeper evicts it.
/// Must exceed `ALIVE_INTERVAL` comfortably — 3x absorbs one or
/// two lost gossip rounds. Worst-case ghost window is
/// `alive_timeout + sweep_interval`.
///
/// Hidden flag
/// `--alive-timeout-secs` so integration tests exercise eviction in
/// seconds instead of minutes.
pub const ALIVE_TIMEOUT: Duration = Duration::from_secs(90);

/// The live value, after any CLI override of [`ALIVE_TIMEOUT`].
///
/// # Examples
///
/// The alive timeout is always positive.
///
/// ```
/// use habilis_network_util::tuning::alive_timeout;
/// use std::time::Duration;
///
/// assert!(alive_timeout() > Duration::ZERO);
/// ```
#[must_use]
pub fn alive_timeout() -> Duration {
    current().alive_timeout
}

/// How often the sweeper walks `last_seen` looking for expired peers.
/// Bounds the maximum statusline staleness from a peer's true
/// disappearance to its eviction. Hidden flag `--sweep-interval-secs`.
pub const SWEEP_INTERVAL: Duration = Duration::from_secs(10);

/// The live value, after any CLI override of [`SWEEP_INTERVAL`].
///
/// # Examples
///
/// The sweep interval is always positive.
///
/// ```
/// use habilis_network_util::tuning::sweep_interval;
/// use std::time::Duration;
///
/// assert!(sweep_interval() > Duration::ZERO);
/// ```
#[must_use]
pub fn sweep_interval() -> Duration {
    current().sweep_interval
}

/// Grace before an **unmeshed joiner** co-hosts the rendezvous anyway
/// (empty mesh ⇒ become the beacon for the next joiner). Rationale:
/// `EventLoopConfig::cohost`. Non-blocking — consulted on heal ticks and
/// at the claim that follows a probe, never delays `ready`; a joiner that meshes co-hosts
/// the moment it has a neighbor, well before this. Hidden flag
/// `--beacon-cohost-grace-secs`.
pub const BEACON_COHOST_GRACE: Duration = Duration::from_secs(10);

/// The live value, after any CLI override of [`BEACON_COHOST_GRACE`].
///
/// # Examples
///
/// The co-host grace is always positive.
///
/// ```
/// use habilis_network_util::tuning::cohost_grace;
/// use std::time::Duration;
///
/// assert!(cohost_grace() > Duration::ZERO);
/// ```
#[must_use]
pub fn cohost_grace() -> Duration {
    current().cohost_grace
}

/// The live value of how often a member reads the liveness of its relay rung, after any override in the process tuning.
///
/// # Examples
///
/// The value is always positive.
///
/// ```
/// use habilis_network_util::tuning::relay_liveness_interval;
/// use std::time::Duration;
///
/// assert!(relay_liveness_interval() > Duration::ZERO);
/// ```
#[must_use]
pub fn relay_liveness_interval() -> Duration {
    relay_times(&current()).liveness_interval
}

/// The live value of how often a member on a later rung probes the rungs below it, after any override in the process tuning.
///
/// # Examples
///
/// The value is always positive.
///
/// ```
/// use habilis_network_util::tuning::relay_return_probe_interval;
/// use std::time::Duration;
///
/// assert!(relay_return_probe_interval() > Duration::ZERO);
/// ```
#[must_use]
pub fn relay_return_probe_interval() -> Duration {
    relay_times(&current()).return_probe_interval
}

/// The live value of how long a lower rung must answer before a member returns to it, after any override in the process tuning.
///
/// # Examples
///
/// The value is always positive.
///
/// ```
/// use habilis_network_util::tuning::relay_return_hold;
/// use std::time::Duration;
///
/// assert!(relay_return_hold() > Duration::ZERO);
/// ```
#[must_use]
pub fn relay_return_hold() -> Duration {
    relay_times(&current()).return_hold
}

/// The margin of [`earlier_run_wait`] over the parts of an end that it sums.
#[cfg(all(unix, feature = "host"))]
const EARLIER_RUN_MARGIN: Duration = Duration::from_secs(1);

/// The live value of how long a start waits for an earlier run of its member that ends: the owner watch sees the
/// exit of the owner, the goodbye leaves, then 1 close budget and the bound of the router, and a margin. A usual end
/// takes 1 to 5 s, and the wait ends with the run. [`NODE_LEAVE`] is longer: it counts the 3 close budgets of the
/// worst leave.
///
/// # Examples
///
/// It is longer than the watch of the owner and a goodbye.
///
/// ```
/// use habilis_network_util::tuning::{LEFT_PROPAGATION, earlier_run_wait, ppid_watch_interval};
///
/// assert!(earlier_run_wait() > ppid_watch_interval() + LEFT_PROPAGATION);
/// ```
#[cfg(all(unix, feature = "host"))]
#[must_use]
pub fn earlier_run_wait() -> Duration {
    ppid_watch_interval()
        .saturating_add(LEFT_PROPAGATION)
        .saturating_add(RENDEZVOUS_CLOSE)
        .saturating_add(ROUTER_SHUTDOWN)
        .saturating_add(EARLIER_RUN_MARGIN)
}

/// The live value of the longest wait between two probe rounds that found no lower rung, after any override in the process tuning.
///
/// # Examples
///
/// The value is always positive.
///
/// ```
/// use habilis_network_util::tuning::relay_reprobe_backoff_max;
/// use std::time::Duration;
///
/// assert!(relay_reprobe_backoff_max() > Duration::ZERO);
/// ```
#[must_use]
pub fn relay_reprobe_backoff_max() -> Duration {
    relay_times(&current()).reprobe_backoff_max
}

/// The live value of how long a move in place waits for the new relay to become the home, after any override in the process tuning.
///
/// # Examples
///
/// The value is always positive.
///
/// ```
/// use habilis_network_util::tuning::relay_home_settle;
/// use std::time::Duration;
///
/// assert!(relay_home_settle() > Duration::ZERO);
/// ```
#[must_use]
pub fn relay_home_settle() -> Duration {
    relay_times(&current()).home_settle
}

/// How long a ping round collects pongs before the daemon
/// emits its `ping_report`. Long enough for a relayed round-trip
/// across the mesh; hidden flag `--ping-window-secs` so tests don't
/// wait the full window.
pub const PING_WINDOW: Duration = Duration::from_secs(10);

/// The live value, after any CLI override of [`PING_WINDOW`].
///
/// # Examples
///
/// The ping window is always positive.
///
/// ```
/// use habilis_network_util::tuning::ping_window;
/// use std::time::Duration;
///
/// assert!(ping_window() > Duration::ZERO);
/// ```
#[must_use]
pub fn ping_window() -> Duration {
    current().ping_window
}

/// How often the CLI daemon re-reads its parent pid to detect orphaning.
/// Hidden flag `--ppid-watch-interval-ms` so the subprocess test sees the
/// self-exit in milliseconds instead of the production seconds.
///
/// Ungated, unlike its accessor: [`Tuning::DEFAULTS`] is one `const` for every
/// target and cannot name a field that disappears off a host.
pub const PPID_WATCH_INTERVAL: Duration = Duration::from_millis(1500);

/// How long a daemon with a lost owner can still run before its process ends, for a daemon that
/// asked for that end. It is longer than a leave takes.
pub const OWNER_EXIT_GRACE: Duration = Duration::from_mins(1);

/// The live value, after any override of [`OWNER_EXIT_GRACE`].
///
/// # Examples
///
/// The grace is always positive.
///
/// ```
/// use habilis_network_util::tuning::owner_exit_grace;
/// use std::time::Duration;
///
/// assert!(owner_exit_grace() > Duration::ZERO);
/// ```
#[cfg(all(unix, feature = "host"))]
#[must_use]
pub fn owner_exit_grace() -> Duration {
    current().owner_exit_grace
}

/// The live value, after any CLI override of [`PPID_WATCH_INTERVAL`].
///
/// Gated with its only caller (`daemon::event_loop::spawn_orphan_watch`): the
/// orphan watch is `libc::getppid`, which arrives with `host`.
///
/// # Examples
///
/// The parent watch interval is always positive.
///
/// ```
/// use habilis_network_util::tuning::ppid_watch_interval;
/// use std::time::Duration;
///
/// assert!(ppid_watch_interval() > Duration::ZERO);
/// ```
#[cfg(all(unix, feature = "host"))]
#[must_use]
pub fn ppid_watch_interval() -> Duration {
    current().ppid_watch_interval.max(Duration::from_millis(1))
}

/// Process tuning sourced **once** at daemon startup from the hidden CLI
/// flags (`--alive-timeout-secs`, …). Replaces the former env-var reads: an
/// experiment is now an edit-the-const + commit, and a subprocess test passes
/// the flag. Production runs on [`Tuning::DEFAULTS`] (the `crate::consts`
/// values) when [`init`] is never called (the in-process path).
///
/// # Examples
///
/// A tuning starts from the defaults, and each builder sets one value.
///
/// ```
/// use std::time::Duration;
///
/// use habilis_network_util::tuning::Tuning;
///
/// let tuning = Tuning::default().heal_interval(Duration::from_secs(3));
/// assert_eq!(tuning.heal_interval, Duration::from_secs(3));
/// ```
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Tuning {
    /// How long a peer may stay silent before it is quiet.
    pub alive_timeout: Duration,
    /// How often the sweeper looks for expired peers.
    pub sweep_interval: Duration,
    /// How often the mesh checks its links and heals them.
    pub heal_interval: Duration,
    /// How often the backfill tick runs: a node asks its peers for messages it may have missed.
    pub backfill_interval: Duration,
    /// How long an unmeshed joiner waits before it co-hosts the rendezvous anyway.
    pub cohost_grace: Duration,
    /// How long a ping round collects pongs before it reports.
    pub ping_window: Duration,
    /// How often the daemon checks that its parent process is alive.
    pub ppid_watch_interval: Duration,
    /// How long the mesh may stay unhealthy before it re-bootstraps.
    pub heal_stall_threshold: Duration,
    /// How long with no verified inbound gossip, while peers are known, before the node re-bridges and re-announces.
    pub starvation_threshold: Duration,
    /// How often a directory advertiser re-broadcasts its mesh.
    pub advertise_interval: Duration,
    /// How long a directory entry stays listed without a new advertisement.
    pub directory_expiry: Duration,
    /// Whether a directory advertiser keeps its mesh unlisted.
    pub directory_private: bool,
    /// How often a node revisits the rendezvous to meet split islands.
    pub rendezvous_periodic_return: Duration,
    /// Whether a topic mesh looks up peers over mDNS only.
    pub topic_mdns_only: bool,
    /// The least time between two refreshes of the `PeerInfo` of a node.
    pub peerinfo_refresh_min: Duration,
    /// How much a live member adds to the refresh period.
    pub peerinfo_refresh_per_peer: Duration,
    /// How often a member reads the liveness of its relay rung.
    pub relay_liveness_interval: Duration,
    /// How often a member on a later relay rung probes the rungs below it.
    pub relay_return_probe_interval: Duration,
    /// How long a lower relay rung must answer every round before a member returns to it.
    pub relay_return_hold: Duration,
    /// The longest wait between two probe rounds that found no lower relay rung.
    pub relay_reprobe_backoff_max: Duration,
    /// How long a move in place waits for the new relay to become the home.
    pub relay_home_settle: Duration,
    /// How long a daemon with a lost owner can still run before its process ends.
    pub owner_exit_grace: Duration,
}

impl Tuning {
    /// Set how often the daemon checks that its parent or owner is alive.
    #[must_use]
    pub fn ppid_watch_interval(mut self, ppid_watch_interval: Duration) -> Self {
        self.ppid_watch_interval = ppid_watch_interval;
        self
    }

    /// Set how long a daemon with a lost owner can still run.
    #[must_use]
    pub fn owner_exit_grace(mut self, owner_exit_grace: Duration) -> Self {
        self.owner_exit_grace = owner_exit_grace;
        self
    }

    /// Set how often the backfill tick runs.
    #[must_use]
    pub fn backfill_interval(mut self, backfill_interval: Duration) -> Self {
        self.backfill_interval = backfill_interval;
        self
    }

    /// Set how often the heal tick runs.
    #[must_use]
    pub fn heal_interval(mut self, heal_interval: Duration) -> Self {
        self.heal_interval = heal_interval;
        self
    }

    /// Set how often the sweeper looks for expired peers.
    #[must_use]
    pub fn sweep_interval(mut self, sweep_interval: Duration) -> Self {
        self.sweep_interval = sweep_interval;
        self
    }

    /// Set the least time between two refreshes of the `PeerInfo` of a node.
    #[must_use]
    pub fn peerinfo_refresh_min(mut self, peerinfo_refresh_min: Duration) -> Self {
        self.peerinfo_refresh_min = peerinfo_refresh_min;
        self
    }

    /// Set how much a live member adds to the refresh period.
    #[must_use]
    pub fn peerinfo_refresh_per_peer(mut self, peerinfo_refresh_per_peer: Duration) -> Self {
        self.peerinfo_refresh_per_peer = peerinfo_refresh_per_peer;
        self
    }

    /// Set the co-host grace period.
    #[must_use]
    pub fn cohost_grace(mut self, cohost_grace: Duration) -> Self {
        self.cohost_grace = cohost_grace;
        self
    }

    /// Set how often a member reads the liveness of its relay rung.
    #[must_use]
    pub fn relay_liveness_interval(mut self, relay_liveness_interval: Duration) -> Self {
        self.relay_liveness_interval = relay_liveness_interval;
        self
    }

    /// Set how often a member on a later rung probes the rungs below it.
    #[must_use]
    pub fn relay_return_probe_interval(mut self, relay_return_probe_interval: Duration) -> Self {
        self.relay_return_probe_interval = relay_return_probe_interval;
        self
    }

    /// Set how long a lower rung must answer before a member returns to it.
    #[must_use]
    pub fn relay_return_hold(mut self, relay_return_hold: Duration) -> Self {
        self.relay_return_hold = relay_return_hold;
        self
    }

    /// Set the longest wait between two probe rounds that found no lower rung.
    #[must_use]
    pub fn relay_reprobe_backoff_max(mut self, relay_reprobe_backoff_max: Duration) -> Self {
        self.relay_reprobe_backoff_max = relay_reprobe_backoff_max;
        self
    }

    /// Set how long a move in place waits for the new relay to become the home.
    #[must_use]
    pub fn relay_home_settle(mut self, relay_home_settle: Duration) -> Self {
        self.relay_home_settle = relay_home_settle;
        self
    }

    /// Set how long a member waits before it asks for the rendezvous again.
    #[must_use]
    pub fn rendezvous_periodic_return(mut self, rendezvous_periodic_return: Duration) -> Self {
        self.rendezvous_periodic_return = rendezvous_periodic_return;
        self
    }
}

impl Tuning {
    /// The production defaults, all from `crate::consts`.
    pub const DEFAULTS: Self = Self {
        alive_timeout: ALIVE_TIMEOUT,
        sweep_interval: SWEEP_INTERVAL,
        heal_interval: HEAL_INTERVAL,
        backfill_interval: BACKFILL_INTERVAL,
        cohost_grace: BEACON_COHOST_GRACE,
        ping_window: PING_WINDOW,
        ppid_watch_interval: PPID_WATCH_INTERVAL,
        heal_stall_threshold: HEAL_STALL_THRESHOLD,
        starvation_threshold: STARVATION_THRESHOLD,
        advertise_interval: ADVERTISE_INTERVAL,
        directory_expiry: DIRECTORY_EXPIRY,
        directory_private: false,
        rendezvous_periodic_return: RENDEZVOUS_PERIODIC_RETURN,
        topic_mdns_only: false,
        peerinfo_refresh_min: PEERINFO_REFRESH_MIN,
        peerinfo_refresh_per_peer: PEERINFO_REFRESH_PER_PEER,
        relay_liveness_interval: RELAY_LIVENESS_INTERVAL,
        relay_return_probe_interval: RELAY_RETURN_PROBE_INTERVAL,
        relay_return_hold: RELAY_RETURN_HOLD,
        relay_reprobe_backoff_max: RELAY_REPROBE_BACKOFF_MAX,
        relay_home_settle: RELAY_HOME_SETTLE,
        owner_exit_grace: OWNER_EXIT_GRACE,
    };
}

impl Default for Tuning {
    fn default() -> Self {
        Self::DEFAULTS
    }
}

static TUNING: sync::OnceLock<Tuning> = sync::OnceLock::new();

/// Install the process tuning, once, at daemon startup (from the parsed CLI
/// flags). It must run before anything reads a value that it sets: the relay follower reads its
/// times once, when it starts, so a call after a follower started does not reach that follower. A second call is ignored; if never called (in-process: library API or MCP), `current`
/// returns [`Tuning::DEFAULTS`].
///
/// # Examples
///
/// Init sets the tuning that the getters read.
///
/// ```
/// use habilis_network_util::tuning::{Tuning, heal_interval, init};
///
/// init(Tuning::default());
/// assert_eq!(heal_interval(), Tuning::default().heal_interval);
/// ```
pub fn init(tuning: Tuning) {
    let _ = TUNING.set(tuning);
}

fn current() -> Tuning {
    TUNING.get().copied().unwrap_or(Tuning::DEFAULTS)
}

#[cfg(kani)]
mod proofs;

/// The 5 times of the relay rung follower, as the getters read them.
struct RelayTimes {
    liveness_interval: Duration,
    return_probe_interval: Duration,
    return_hold: Duration,
    reprobe_backoff_max: Duration,
    home_settle: Duration,
}

/// The times as the getters read them. The builders and the public fields take any `Duration`,
/// so the getters are the boundary: each time has a floor of 1 ms, and the cap of the backoff is at
/// least the base interval, or an empty round would cut the wait and an outage would probe more
/// often, not less. A positive override passes through.
fn relay_times(tuning: &Tuning) -> RelayTimes {
    let floor = Duration::from_millis(1);
    let return_probe_interval = tuning.relay_return_probe_interval.max(floor);
    RelayTimes {
        liveness_interval: tuning.relay_liveness_interval.max(floor),
        return_probe_interval,
        return_hold: tuning.relay_return_hold.max(floor),
        reprobe_backoff_max: tuning.relay_reprobe_backoff_max.max(return_probe_interval),
        home_settle: tuning.relay_home_settle.max(floor),
    }
}

/// How often the daemon re-asserts `peer_count` +
/// `last_updated` into the session state file even when membership is
/// unchanged. A fresh `last_updated` is what external readers (the
/// shell statusline) treat as liveness — file presence alone would
/// show a false pill after a hard crash. Coupled to the statusline's
/// staleness window, which must stay >= ~3x this value (currently 30s
/// for a 10s cadence); change both together.
pub const STATE_REFRESH: Duration = Duration::from_secs(10);

/// Cadence of the unconditional gossip healer (`gossip::heal::tick_heal`).
/// The default balances fast re-mesh after a partition against
/// steady-state cost — one detached rendezvous connect-probe plus one
/// `HyParView` control message per tick when already healthy. Hidden flag
/// `--heal-interval-secs` so the subprocess reliability tests collapse the
/// multi-cycle rendezvous-handoff floor to seconds. Clamped to `>= 1 s`.
pub const HEAL_INTERVAL: Duration = Duration::from_secs(15);

/// The live value, after any CLI override of [`HEAL_INTERVAL`].
///
/// # Examples
///
/// The heal interval is always positive.
///
/// ```
/// use habilis_network_util::tuning::heal_interval;
/// use std::time::Duration;
///
/// assert!(heal_interval() > Duration::ZERO);
/// ```
#[must_use]
pub fn heal_interval() -> Duration {
    current().heal_interval.max(Duration::from_secs(1))
}

/// How long a meshed member may hold no gossip link before the census calls it a silent
/// partition: one heal and one census tick. The heal arm re-bridges a member that lost its
/// links, so a shorter gap is a heal that is on its way, or a link that was closed on purpose;
/// a longer one is a heal that did not work.
///
/// # Examples
///
/// The silent partition time is always positive.
///
/// ```
/// use habilis_network_util::tuning::silent_partition_after;
/// use std::time::Duration;
///
/// assert!(silent_partition_after() > Duration::ZERO);
/// ```
#[must_use]
pub fn silent_partition_after() -> Duration {
    heal_interval().saturating_add(STATE_REFRESH)
}

/// Consecutive failed gossip-topic resubscribe attempts (one per heal
/// tick after the stream terminally ends) before the daemon gives up
/// and shuts down. A subscribe error means the gossip actor itself is
/// gone — endpoint closed, unrecoverable — so 8 (~2 min at the default
/// heal cadence) is generosity, not hope; a deaf daemon must not pose as
/// a live member forever.
pub const RESUBSCRIBE_MAX_ATTEMPTS: u32 = 8;

/// Backoff bounds between failed IPC `accept`s. An accept error is
/// almost always transient (fd exhaustion under load, an aborted
/// handshake), so the listener retries forever instead of dying — the
/// backoff (doubling MIN→MAX, reset on any successful accept) just
/// keeps a persistently failing listener from spinning hot.
///
/// `host`-only with the listener itself — a browser binds no socket.
#[cfg(feature = "host")]
pub const IPC_ACCEPT_BACKOFF_MIN: Duration = Duration::from_millis(100);
#[cfg(feature = "host")]
/// The longest wait between two tries to accept an IPC connection.
pub const IPC_ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Per-connection IPC I/O deadline: how long the daemon waits for a
/// connected client to send its command line, and for the response
/// write to complete. A client that connects and goes silent would
/// otherwise pin a task + fd for the daemon's lifetime; well above any
/// real `msg`/`poll` round-trip, so only a hung client ever hits it.
#[cfg(feature = "host")]
pub const IPC_IO_TIMEOUT: Duration = Duration::from_secs(10);

/// Readiness gate: how long to wait for the daemon's `--state-file` to
/// report `ready: true` before giving up (the `--timeout-secs` default),
/// and the fixed interval between file reads while waiting. 30s covers a
/// cold daemon start (the file appears sub-second once the process is up).
/// Client-side, so these are not part of the daemon `Tuning` struct.
pub const READY_MAX: Duration = Duration::from_secs(30);
/// How often the readiness gate reads the state file while it waits.
pub const READY_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How fresh a `ready: true` state-file write must be for the gate to trust
/// it. A live daemon rewrites the file every `STATE_REFRESH` (10s), so
/// a `last_updated` older than this window means the writer is gone — e.g. a
/// `ready: true` file left behind by a prior daemon killed with SIGKILL (which
/// skips the file-removing shutdown path). Two heartbeats of slack absorbs a
/// missed refresh without trusting a truly stale file.
pub const READY_FRESH: Duration = STATE_REFRESH.saturating_mul(2);

/// Floor on one long-poll re-issue cycle. Normally dormant — a parked
/// read returns at the ~60s cap, far above it — it only engages when the
/// daemon degrades a long read to an immediate empty (waiter registry at
/// `POLL_WAITERS_CAP`), keeping the CLI's re-poll loop from spinning hot.
/// Client-side, so not part of the daemon `Tuning` struct.
pub const POLL_LONG_MIN_CYCLE: Duration = Duration::from_secs(1);

/// Upper bound on the healer's detached rendezvous connect-probe.
/// Generous enough to absorb a public relay/lookup warmup after a
/// real network change, capped well under the default heal interval so
/// at most one probe task is ever outstanding (probe sites clamp to
/// `heal_interval()` to preserve that when tests shorten the
/// cadence).
pub const HEAL_PROBE: Duration = Duration::from_secs(5);

/// The time that a holder has for its answer to an ask, from the connection of the relay of the prober. An ask ends
/// when this time and [`HEAL_PROBE`] from its start are both over, so a relay that connects within 1 s costs nothing.
///
/// It follows the dial, which starts with the ask. With no answer, the first packet goes out at 0, and again at about
/// 1, 3 and 7 s (`initial_rtt` of 333 ms in `noq-proto/src/config/transport.rs`: the first wait is 3 of them, and each
/// one doubles). A packet that finds no connection waits for it. So [`HEAL_PROBE`] holds 3 packets and 2 s for the
/// last answer, and a later relay still leaves the holder 4 s, the longest wait between two of these packets.
pub const HOLDER_ANSWER: Duration = Duration::from_secs(4);

const _: () = assert!(
    HOLDER_ANSWER.as_millis() < HEAL_PROBE.as_millis(),
    "a relay that connects soon costs an ask no time"
);

/// The budget of the probe of a holder that reads the record of the rendezvous id in the DHT, in
/// place of [`HEAL_PROBE`]. A get of a long-lived DHT client ended in 4.4 to 4.8 s when it ended at
/// all, and 14 of 17 gets of one run did not end in 5 s: each was cut and heard as no record, and the
/// holder that read nothing for 4 minutes never saw the rival that served the same id. 12 s leaves
/// room for the read (10 s, see `rival_probe`) and for the dial that follows, and stays under the
/// default heal interval of 15 s, so at most one probe is outstanding (probe sites clamp to
/// `heal_interval()`).
pub const DHT_HOLDER_PROBE: Duration = Duration::from_secs(12);

/// Probe budget for the resume-edge hard heal. Longer than
/// `HEAL_PROBE` because a cold relay re-home after a freeze
/// routinely exceeds the steady-state 5s; the path is rare so a probe
/// that briefly outlives one heal interval (still detached) is fine.
pub const HEAL_HARD_PROBE: Duration = Duration::from_secs(20);

/// The longest wait between two rival probes of a member that keeps finding the rival.
/// A probe is a throwaway endpoint and a relay registration, and without a back-off every
/// member that holds no rendezvous starts one at each heal tick. The wait doubles with each
/// probe that finds the rival, from one heal interval up to this value (or 8 heal intervals,
/// if that is less: tests shorten the heal interval and must keep their cadence).
///
/// Cost: when the host of the rendezvous dies, the first probe after the death comes sooner
/// than this wait. The members that hold a link to the rendezvous do not wait: the
/// reclaim window opens at the `NeighborDown` and is not held back. Nor does a member that knew
/// the host by its word: the window opens when that word ends ([`HOLDER_WORD`]). The members with
/// neither probe on their own phases. With N such members at the longest wait, the first probe
/// comes after about 120 / N s on average: 40 s at N = 4, 5 s at N = 24. The worst case, with
/// all phases aligned, is the full 120 s; a new joiner then waits that long, plus the two
/// free readings and the claim, as it does today. The jitter on the wait keeps the phases apart.
pub const HEAL_PROBE_BACKOFF_MAX: Duration = Duration::from_mins(2);

/// A heal inter-tick gap above this length means the process was
/// frozen between ticks (App Nap / coalescing / sleep) and must hard
/// re-bootstrap. Safely above the default heal interval (15s) so normal
/// slack never trips it. Hidden flag `--heal-stall-threshold-secs` so subprocess
/// tests drive it in seconds; a test shortening `--heal-interval-secs`
/// must keep this comfortably above the cadence it injects.
pub const HEAL_STALL_THRESHOLD: Duration = Duration::from_mins(1);

/// The live value, after any CLI override of [`HEAL_STALL_THRESHOLD`].
///
/// # Examples
///
/// The heal stall threshold is always positive.
///
/// ```
/// use habilis_network_util::tuning::heal_stall_threshold;
/// use std::time::Duration;
///
/// assert!(heal_stall_threshold() > Duration::ZERO);
/// ```
#[must_use]
pub fn heal_stall_threshold() -> Duration {
    current().heal_stall_threshold
}

/// No verified inbound gossip for this long, while real peers are known,
/// trips the heal arm's starvation watchdog (re-bridge + re-announce; see
/// `gossip::heal::recover_from_starvation`). Keyed on traffic, not the link
/// view — links can look alive while nothing flows (the roster-collapse
/// signature). Hidden flag `--starvation-threshold-secs`, its own knob so
/// the tests' short-evict profile doesn't arm it everywhere.
pub const STARVATION_THRESHOLD: Duration = ALIVE_TIMEOUT.saturating_mul(2);

/// The live value, after any CLI override of [`STARVATION_THRESHOLD`].
///
/// # Examples
///
/// The starvation threshold is always positive.
///
/// ```
/// use habilis_network_util::tuning::starvation_threshold;
/// use std::time::Duration;
///
/// assert!(starvation_threshold() > Duration::ZERO);
/// ```
#[must_use]
pub fn starvation_threshold() -> Duration {
    current().starvation_threshold
}

/// How long the word of a member that it holds the rendezvous counts after its last frame, while no link to it is up.
/// A live member sends a frame each [`ALIVE_INTERVAL`] at least, so its word ends only when a frame did not come and
/// half an interval more passed.
///
/// When the last word ends, a member that holds nothing asks at once who serves the rendezvous, and claims it after 2
/// free readings in a row. An ask that finds nobody takes [`HEAL_PROBE`] when its relay connects within 1 s, and at most
/// [`HEAL_PROBE`] and [`HOLDER_ANSWER`] (9 s) when it connects later. Each ask starts at the next reclaim tick. So the
/// claim comes at most 2 x (5 + 0.4) = 10.8 s after the end of the last word, and 2 x (9 + 0.4) = 18.8 s with the
/// slowest relay. With a relay that connects within 1 s:
/// - 11.3 s after a holder starts to leave (0.5 s for its goodbye);
/// - 55.8 s after the last frame of a holder that says nothing any more.
pub const HOLDER_WORD: Duration = Duration::from_secs(45);

const _: () = assert!(
    HOLDER_WORD.as_millis() > ALIVE_INTERVAL.as_millis()
        && HOLDER_WORD.as_millis() < ALIVE_TIMEOUT.as_millis(),
    "the word of a holder outlives the wait for its next frame, and ends before the member is evicted"
);

/// How long the event-driven failover burst keeps retrying
/// `beacon::ensure` after a beacon-loss `NeighborDown`. Must
/// comfortably exceed the departing beacon's graceful-shutdown grace
/// (it broadcasts `Left`, sleeps, then exits and releases the UDP
/// socket) so the survivor is still retrying when the port frees.
///
/// On a public mesh it says when the first ask before a claim can start. The second one follows the first, after the
/// window too.
pub const RECLAIM_WINDOW: Duration = Duration::from_secs(6);

/// Cadence of the fast reclaim burst while the window (above) is open.
pub const RECLAIM_INTERVAL: Duration = Duration::from_millis(400);

/// How often a member repeats that every port of its room's ladder is held by other processes
/// (`daemon::cohost_arm`: the warning and the event of the app).
///
/// The walk runs at every heal tick and at every tick of the reclaim burst, and the state does
/// not change in between. A line every heal tick is 240 lines an hour in the log and in the
/// terminal of the user, who can do nothing about it but free a port. Five minutes says it again
/// often enough for a session that was started later or a scrolled screen.
pub const NO_RUNG_REPEAT: Duration = Duration::from_mins(5);

/// Max remembered `quiet` (silence-evicted but maybe-returning) peers.
/// `quiet` is drained only when a peer returns, so without a cap a churn / sybil
/// stream of one-shot nicknames would grow it without bound — the one unbounded
/// collection we own. Evicting a long-departed peer that never came back costs
/// only a missed `peer_return` surface — acceptable. Generously above any
/// realistic live roster.
pub const QUIET_CAP: usize = 1024;

/// Max protocol versions that the loop has named in an error line. A frame that names another
/// version does not parse, so the key of its sender is not proven: the line is once for each
/// version. The set takes no version past the cap, and one line says that many are unknown, so a
/// sender that makes up versions gets neither memory nor a line for each frame.
pub const UNSUPPORTED_VERSION_CAP: usize = 16;

/// Minimum gap between our own re-dials of the *same* peer
/// learned via `PeerInfo` (`gossip::recv::handle_peer_info`). Caps the
/// membership amplifier so a flapping/unstable peer is re-linked at most once
/// per window instead of once per flap — the fix for the mesh-wide CPU
/// runaway. `10s`: exceeds the QUIC idle timeout (a truly-gone peer isn't
/// aggressively re-dialed) and is ≤ the default heal interval (15s), so the
/// healer stays the backstop for legitimate re-bridge. iroh-gossip's own membership
/// still maintains links independently — this only throttles *our* piling-on.
pub const RELINK_COOLDOWN: Duration = Duration::from_secs(10);

/// How long after a proven pair loses its gossip link it is grafted again, before the
/// jitter of 30 %. The heal tick would take 10 to 15 s. The relink cooldown above paces a pair
/// that flaps. Both ends of a pair plan it, so the two grafts can cross: the tie-break of the
/// fork keeps one of the two links.
pub const REGRAFT_AFTER: Duration = Duration::from_secs(1);

/// How many session rounds a node holds in flight when it offers a lane session. The rounds that
/// it answers count too: the budget is the rounds of the admission table. A browser pays an ICE
/// gathering budget per round, and at formation a node would start one round per member. The
/// members left out of a pass are picked by the next one, and by the end of any round.
pub const LANE_OFFERS_IN_FLIGHT: usize = 4;

/// How long the pass at the end of a round leaves out a member whose last round failed, the first
/// time. The end of the failed round is what runs that pass, so without a wait a peer that refuses
/// fast is offered hundreds of rounds each second. The first wait is short, because a peer that
/// never offers, a browser for example, has no other offer before the alive tick, up to
/// [`ALIVE_INTERVAL`] away. Each further failure in a row doubles the wait, up to
/// [`FAILED_ROUND_RETRY_MAX`].
pub const FAILED_ROUND_RETRY: Duration = Duration::from_secs(1);

/// The longest wait after failed rounds in a row. No event tells of each fault that ends, so this is
/// also how long a pair that can connect again waits at most. With 64 members that never connect, 8 s
/// costs 3 times the rounds of 30 s, and 15 s costs 1.7 times.
pub const FAILED_ROUND_RETRY_MAX: Duration = Duration::from_secs(15);

/// A session that ends sooner than this after its attach counts as one more failed round in the row of its
/// peer. It is the longest wait of that row: with a shorter limit, a session that lives a little longer than the
/// limit each time would be offered again with no wait.
pub const SESSION_LIVED_AFTER: Duration = FAILED_ROUND_RETRY_MAX;

/// How many events the mesh topic may queue for the splitter before iroh-gossip reports a lag
/// and keeps the subscription (the engine counts the lag). It is also the size of the queue of
/// mesh messages to the event loop. This is iroh's default, 2048: at most 8 MB of queued events
/// (each holds a message of up to 3840 bytes).
pub const MESH_TOPIC_EVENTS_CAP: usize = 2048;

/// How long a node may hold fewer than G peers, and how long it waits between two fallbacks,
/// before a graft asks with a `Join` instead of a low priority request. A node that is 1 peer
/// short asks only if a peer refused it within the last `STARVED`. A low priority request
/// evicts nobody, so a member that arrives when every other member is full gets no link from it. A `Join` to a full peer
/// evicts a random neighbor of it, and the `ForwardJoin` walk ends in high priority requests
/// that evict more: up to 1 + 2(G - 1) peers drop a link. Each of them is 1 peer short and
/// asks its own `Join` after `STARVED`, so a fallback starts a chain. The chain ends when 2
/// short nodes that are not linked to each other graft one another. A node that is 1 peer short
/// by structure (the sum of the caps is odd, or the 2 short nodes are linked to each other)
/// asks at most 1 `Join` per `STARVED` for ever, while a peer keeps refusing it: the wait of a
/// refusing peer grows to 15 minutes: with 1 or 2 candidates, about once per 15 minutes in the long run; with 3 or more, the refusals of the different peers fall in different windows, and it is 1 `Join` per `STARVED`. One fallback
/// per 300 s per short node is at most 0.2 `Join` per short node per minute, and each `Join` evicts
/// up to 1 + 2(G - 1) links.
pub const STARVED: Duration = Duration::from_mins(5);

/// How often an advertising `create` re-broadcasts its mesh id into
/// the directory. Short enough that a fresh discoverer sees every live
/// mesh within one cycle (the join-horizon only surfaces ads stamped
/// after the discoverer joined), long enough that the directory stays
/// quiet — directory traffic is one tiny message per advertiser per
/// interval. Hidden flag `--advertise-interval-secs` so the subprocess directory test re-ads
/// quickly.
pub const ADVERTISE_INTERVAL: Duration = Duration::from_secs(20);

/// The live value, after any CLI override of [`ADVERTISE_INTERVAL`].
///
/// # Examples
///
/// The advertise interval is always positive.
///
/// ```
/// use habilis_network_util::tuning::advertise_interval;
/// use std::time::Duration;
///
/// assert!(advertise_interval() > Duration::ZERO);
/// ```
#[must_use]
pub fn advertise_interval() -> Duration {
    current().advertise_interval
}

/// How long a discoverer keeps showing a mesh after its last ad. A
/// publisher that exits stops re-broadcasting, so its listing ages out
/// within this window. ~3× `ADVERTISE_INTERVAL` so one or two lost
/// gossip rounds don't flicker a live mesh out of the list. Hidden flag
/// `--directory-expiry-secs` so the subprocess directory test can shorten the
/// `mesh_lost` window.
pub const DIRECTORY_EXPIRY: Duration = Duration::from_mins(1);

/// The live value, after any CLI override of [`DIRECTORY_EXPIRY`].
///
/// # Examples
///
/// The directory expiry is always positive.
///
/// ```
/// use habilis_network_util::tuning::directory_expiry;
/// use std::time::Duration;
///
/// assert!(directory_expiry() > Duration::ZERO);
/// ```
#[must_use]
pub fn directory_expiry() -> Duration {
    current().directory_expiry
}

/// Topic meshes are the public preset; the `--topic-mdns-only` flag narrows
/// their lookups to mDNS (no DHT, no relay). **Test-only** (hidden flag): the
/// beacon-claim race is otherwise unreachable in CI (no public relay), same
/// rationale as `--directory-private` — see `tests/topic_split.rs`.
///
/// # Examples
///
/// The test hook is off by default.
///
/// ```
/// use habilis_network_util::tuning::topic_mdns_only_for_test;
///
/// assert!(!topic_mdns_only_for_test());
/// ```
#[must_use]
pub fn topic_mdns_only_for_test() -> bool {
    current().topic_mdns_only
}

/// Directories are public by default; the `--directory-private` flag flips
/// `directory_mesh` to the loopback ladder and relaxes the `--advertise`
/// requires-`--public` guard. **Test-only** (hidden flag): the live
/// advertise→discover path is otherwise unreachable in CI (no public relay) —
/// see `tests/directory.rs`.
///
/// # Examples
///
/// The test hook is off by default.
///
/// ```
/// use habilis_network_util::tuning::directory_private_for_test;
///
/// assert!(!directory_private_for_test());
/// ```
#[must_use]
pub fn directory_private_for_test() -> bool {
    current().directory_private
}

/// The longest wait for the home relay of an endpoint before it mints a blob ticket or a stream
/// hash, so that they carry it. Best effort: the mint does not block past this.
///
/// A ticket or a hash made with no relay stays unusable for a reader that has only the relay, so
/// this covers a slow start: 2 s for a kept relay that is silent, 1 s or more to measure the
/// list, and about 3 s for a home when UDP is blocked.
pub const MINT_ONLINE_WAIT: Duration = Duration::from_secs(8);

/// Per-rung timeout when selecting the public-mode bootstrap relay
/// (`habilis_network::net`'s bootstrap-rung selection) and when the beacon polls
/// its own rung's liveness. The selector probes every rung of the relay
/// list at once and homes on the lowest rung whose pinned endpoint
/// reaches `online()` within this budget. A rung that does not answer in
/// time is treated as unreachable, so the walk of a list of silent rungs
/// takes one budget, not one for each rung.
///
/// Set to iroh's `NET_REPORT_TIMEOUT` (10s): `online()`'s own docs say
/// to use a timeout close to it so at least one net-report has been
/// attempted — a shorter budget can misjudge a healthy-but-slow relay
/// as down and trigger a spurious fall-through.
pub const RELAY_RUNG_PROBE: Duration = Duration::from_secs(10);

/// The delay between the start of the probe of one relay rung and the start of the next, in a
/// walk of the list. A rung that says no starts the next at once. A healthy rung answers in
/// 0.3 to 0.5 s, so it answers before the next rung starts, and the later rungs see no probe. 7
/// silent rungs below a live one add 7 s to the walk, beside a probe window of 10 s.
pub const RELAY_RUNG_STAGGER: Duration = Duration::from_secs(1);

/// How long a member that orders its relay rungs by speed waits for the other rungs after the first
/// one answers. A healthy rung on another continent answers within it, and a silent rung costs no
/// more than this.
pub const RELAY_SPEED_GRACE: Duration = Duration::from_secs(1);

/// How long the probe of a kept home relay has to be accepted before the relay counts as silent.
/// The probe asks for no QUIC address discovery, so blocked UDP does not slow it, and a silent
/// relay still leaves a caller, which waits 5 s, the time to measure again.
pub const RELAY_KEPT_PROBE: Duration = Duration::from_secs(2);

/// The most that a measurement of a relay list may take, in probe windows ([`RELAY_RUNG_PROBE`]).
/// A probe ends within 1 window, and it takes some more to bind and close its endpoint.
pub const RELAY_MEASUREMENT_WINDOWS: u32 = 3;

/// How long the speeds of a relay list stay good: a peer endpoint that is built within it of a
/// measurement opens no probe, and a peer endpoint measures again each time that it ends.
pub const RELAY_SPEED_MAX_AGE: Duration = Duration::from_mins(5);

/// The part of [`RELAY_SPEED_MAX_AGE`] by which the period of a member between 2 measurements
/// varies, each way, so that members that start together do not measure together.
pub const RELAY_SPEED_JITTER: f64 = 0.2;

/// The longest random wait before a measurement after the relay of a member failed, so that the
/// members that lose one relay together do not measure together.
pub const RELAY_FAILURE_JITTER: Duration = Duration::from_secs(2);

/// The longest wait between 2 measurements of a member whose relay stays dead, before jitter. It is
/// well under [`RELAY_SPEED_MAX_AGE`]: such a member has no relay, so it must not wait that long
/// when another relay comes back.
pub const RELAY_FAILURE_BACKOFF_MAX: Duration = Duration::from_mins(2);

/// How often the beacon polls whether its current relay rung is still
/// connected (`timeout(RELAY_RUNG_PROBE, online())` on its own
/// endpoint). Off the event loop, inside the beacon co-host task.
pub const RELAY_LIVENESS_INTERVAL: Duration = Duration::from_secs(10);

/// Debounce: consecutive failed liveness polls before the beacon
/// concludes its rung is gone and re-walks the list. >1 so a single
/// transient blip (iroh auto-reconnects its home relay within a tick)
/// does not thrash the beacon between rungs.
pub const RELAY_LIVENESS_FAILS_TO_EVICT: u32 = 2;

/// Relay-less rediscovery backoff bounds. When the beacon holds **no**
/// rung (every list rung was unreachable), it keeps re-walking the
/// list to rediscover a recovered rung — but backs off between
/// rounds (`crate::lookup::next_relay_backoff`, doubling from MIN to
/// MAX) so an all-down list isn't hammered. The MIN is the first
/// inter-round wait; MAX caps it (still re-walking forever, just
/// sparsely). Distinct from `RELAY_LIVENESS_INTERVAL`, which is the
/// *homed* poll cadence (cheap, no backoff).
pub const RELAY_REPROBE_BACKOFF_MIN: Duration = Duration::from_secs(30);
/// The longest wait between two re-probes of a relay rung.
pub const RELAY_REPROBE_BACKOFF_MAX: Duration = Duration::from_mins(5);

/// How often a member homed on a later relay rung probes the rungs below it, to return to a lower
/// rung that came back. A round binds one probe endpoint for each lower rung, about 15 ms of CPU
/// each, so a round each minute costs nothing that a member feels.
pub const RELAY_RETURN_PROBE_INTERVAL: Duration = Duration::from_mins(1);

/// How long a lower relay rung must answer every probe round before a member returns to it: 4
/// rounds in a row. A relay that restarts or flaps would otherwise move every member back and
/// forth, and each move drops the relay paths of the member for a moment.
///
/// The hold applies to a return from a healthy rung only. When the rung of a member fails, the
/// member walks the whole list, and the walk can pick a healthy lower rung at once, with no
/// hold. That is by design: the member has to leave its rung anyway, and the lowest rung that
/// answers is the rung that every member picks.
pub const RELAY_RETURN_HOLD: Duration = Duration::from_mins(3);

/// How often the holder of the rendezvous asks one later relay rung whether another holder serves
/// the id there. A relay that is full refuses a joiner, and the joiner claims the rendezvous on a
/// later rung, where the members on the full relay do not look. An ask costs one short connection to
/// one relay. The rung after the own one gets every other ask, so it is asked every 2 intervals, or
/// every interval when it is the only later rung. A holder on the last rung asks nobody.
/// That is no bound on the time to the link: an ask can miss, and on a mesh whose relay carries no
/// payload the link also waits for a direct path.
pub const LATER_RUNG_ASK_INTERVAL: Duration = Duration::from_mins(1);

/// The most connections that 1 door serves at once. A further one is closed at once.
pub const DOOR_MAX_CONNECTIONS: usize = 16;

/// How long 1 knock at a door may take, from the accept to the close.
pub const DOOR_KNOCK: Duration = Duration::from_secs(3);

/// The most handshakes and open connections of 1 door together. A further attempt is refused
/// before its handshake.
pub const DOOR_MAX_PENDING: usize = 32;

/// How long a door waits for the joiner to close after the answer.
pub const DOOR_LINGER: Duration = Duration::from_secs(1);

/// The receive and send windows of a connection to a door. A knock is 1 byte and its answer 32.
pub const DOOR_WINDOW: u32 = 1024;

/// The idle timeout of a connection to a door.
pub const DOOR_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long after a knock of a joiner leads to a dial before another one of it does.
pub const DOOR_COOLDOWN: Duration = Duration::from_secs(15);

/// How many knocks, over all the doors of a node, lead to a dial at once.
pub const DOOR_BURST: u32 = 8;

/// How long until 1 more knock may lead to a dial, up to [`DOOR_BURST`].
pub const DOOR_REFILL: Duration = Duration::from_secs(1);

/// The most joiners that a node remembers in their cooldown. Ids are free, so the table has a cap.
/// The budget lets fewer than this in during 1 cooldown.
pub const DOOR_COOLDOWN_SLOTS: usize = 32;

/// The most given-up signalling rounds that a node remembers, so that a success of one that waits
/// for the event loop starts nothing. It waits for a short time only, in which the door budget
/// lets fewer than this be dialled.
pub const GIVEN_UP_ROUNDS: usize = 64;

/// How long a joiner waits for 1 door to answer.
pub const DOOR_ANSWER: Duration = Duration::from_secs(4);

/// The least time between 2 rounds of knocks of a joiner.
pub const DOOR_KNOCK_SPACING: Duration = Duration::from_secs(3);

/// How long an answer of a door that names a holder outside our mesh holds our claim back.
pub const DOOR_CLAIM_HOLD: Duration = Duration::from_secs(30);

/// At its connection ceiling a holder asks at most 1 `Join` for knocks in this time.
pub const DOOR_JOIN_INTERVAL: Duration = Duration::from_secs(15);
/// How long the link to the joiner of a knock may take. After it, the holder takes back what the
/// knock made.
pub const DOOR_LINK_DEADLINE: Duration = Duration::from_secs(30);
/// The longest wait between 2 rounds of knocks of a member that stays alone.
pub const DOOR_KNOCK_MAX_SPACING: Duration = Duration::from_secs(40);

/// The wait after a door did not open, before the first retry. It doubles each time.
pub const DOOR_RETRY_MIN: Duration = Duration::from_secs(1);

/// The longest wait between 2 tries to open a door.
pub const DOOR_RETRY_MAX: Duration = Duration::from_mins(1);

/// How long a member that moved its relay in place waits for the new relay to become its home
/// before a read of the new rung counts as a failure. The old relay stays the home until the new
/// one connects, so a read in that time finds the new rung not connected, and 2 such reads would
/// walk the list and shed a healthy beacon.
pub const RELAY_HOME_SETTLE: Duration = Duration::from_secs(30);

/// Timeout for *one attempt* of the private-mode rendezvous identity
/// probe. When a ladder rung is `AddrInUse`, a member probes it to tell
/// *our* mesh's beacon (→ stay a peer) from an unrelated mesh squatting
/// the rung (→ try the next rung), or a rung that says nothing (→ stay a
/// peer, and bind it only once it has said nothing for
/// [`RECLAIM_WINDOW`] across walks).
///
/// The probe is a loopback connect to a live listener, so it resolves in
/// milliseconds; this is the cost of a walk that meets a silent rung, and
/// the walk stops at the first one. Kept tight so a contended-rung walk
/// cannot stall the event loop for long.
///
/// One attempt is enough because a silence does not bind: the answer that
/// authorizes an irreversible bind is a failed identity check
/// (`ProbeAnswer::Foreign`: a key that the verifier rejected, or an identity
/// that iroh reads as another), or a rung that has stayed silent for the whole
/// window. A refusal (`ProbeAnswer::Refused`) reads as silence, and so does a
/// host that is too loaded to answer: for a few walks, and it binds nothing.
pub const RENDEZVOUS_PROBE: Duration = Duration::from_secs(1);

/// How long a joiner waits on one busy rung of the loopback ladder at setup, before its first
/// dial. A beacon of our mesh answers a loopback probe in a millisecond; a rung that says nothing
/// in this time stays unread, and the walk reads it later. Short, because it is paid before
/// `ready`, once per busy rung.
pub const SETUP_RUNG_READ: Duration = Duration::from_millis(250);

/// How long a departing member waits for its co-hosted rendezvous endpoint,
/// and for an outstanding rival probe's endpoint, to close
/// (`beacon::Rendezvous::shed_and_wait`, `beacon::RivalProbe::abort_and_close`).
///
/// Bounded because shutdown must not hang on a relay that stopped answering.
/// Exceeding the bound abandons the endpoint, as a shutdown with no wait would. [`NODE_LEAVE`] is derived from this, so the two cannot drift.
///
/// **Not a round number picked for looks.** At 1s it timed out on a live
/// three-peer share: an endpoint homed on two relay rungs spends most of a
/// second shutting its relay actors down (measured ~770ms under
/// `iroh=debug`). At 2s it timed out on every departure that landed while a
/// rival probe was still in its handshake: the probe's close frame is never
/// acknowledged, so iroh's close waits out the QUIC drain, which it documents
/// as "usually 3 seconds". 4s clears that with headroom.
pub const RENDEZVOUS_CLOSE: Duration = Duration::from_secs(4);

/// How long the dials of the rendezvous must be refused in a row before a member takes them for
/// "nobody". A beacon that closes refuses each dial in milliseconds until its endpoint is gone,
/// which takes up to [`RENDEZVOUS_CLOSE`]; one second is the margin.
pub const REFUSED_LONG_ENOUGH: Duration = RENDEZVOUS_CLOSE.saturating_add(Duration::from_secs(1));

/// The wait after a refused probe of the rendezvous before the next one: each probe binds an
/// endpoint and registers at the relay, and a refusal costs it no time.
pub const REFUSED_PROBE_WAIT: Duration = Duration::from_secs(1);

/// The longest time between two refused dials of one row. With one free reading between them, the
/// next refusal comes after two heal ticks (30 s) and at most two probes ([`HEAL_PROBE`], 5 s each):
/// 40 s, and 5 s of margin.
pub const REFUSED_LONGEST_GAP: Duration = Duration::from_secs(45);

/// How far apart the members claim a free rendezvous (`daemon::takeover`). The claim of one must
/// reach the others in this time: a bind, and a `PeerInfo` over gossip. Both together took less
/// than 0.1 s on one host; the rest is for a real relay.
pub const CLAIM_TURN_STEP: Duration = Duration::from_secs(2);

/// The last turn to claim, which every member with this many lower ids or more shares.
pub const CLAIM_TURN_RANKS: u32 = 3;

// A holder that closes and answers nothing at all reads as free. Only the time of the two readings
// that a claim needs keeps the claim behind its close.
const _: () = assert!(
    HEAL_PROBE.as_millis() * 2 > RENDEZVOUS_CLOSE.as_millis(),
    "two free readings take longer than the close of a beacon"
);

/// The wait of the loop after it broadcast `Left`, so that the peers get the frame before the
/// endpoints close. Part of [`NODE_LEAVE`].
pub const LEFT_PROPAGATION: Duration = Duration::from_millis(500);

/// How long the router of the node may take to shut down before the leave closes its endpoint by
/// itself: the wait of `Router::shutdown` in the close of the owned endpoints. It sits in the gap of a
/// bimodal measure: 199 leaves of one test ended in 1 to 3082 ms (p90 3005 ms, the QUIC drain), and 1
/// leave in 200 did not end in more than 11 s. 8 s is 2.6 times the slowest normal leave and under the
/// hang, so a slow runner does not cut a normal leave, and a hang does not hold the leave for ever.
pub const ROUTER_SHUTDOWN: Duration = Duration::from_secs(8);

/// How long `Node::leave` waits for the event loop to end: the whole of `Loop::finish` and the
/// `Left` propagation before it, plus headroom. A node that is not closed in this time is an
/// error, and the loop task is aborted: the node is not closed, and `leave` never says `Ok` for
/// it.
///
/// The sum has 3 close budgets and the bound of the router, not 1 budget. `Loop::finish` awaits 3
/// steps in series, and each is bounded by [`RENDEZVOUS_CLOSE`]: the release of the rendezvous
/// (its closes run concurrently, so the step costs one budget; when the router of the node does
/// not end it costs [`ROUTER_SHUTDOWN`] and then one budget, the close of its endpoint), the close
/// of a beacon that the node shed before the quit, and the closes of the probers (spawned
/// together, so they cost one budget). The end then waits up to [`LOCKS_FOLDER_END_WAIT`] for the
/// locks folder. A shorter limit let
/// `leave` return `Ok` while a close was still in flight, and the runtime that dropped next
/// aborted the close: iroh logs `Endpoint dropped without calling Endpoint::close`. The CLI
/// confirm wait is derived from this value.
pub const NODE_LEAVE: Duration = LEFT_PROPAGATION
    .saturating_add(FINISH_BOUND)
    .saturating_add(Duration::from_secs(2));

/// The steps of `Loop::leave_network`: the bound of the router and the 3 close budgets.
const NETWORK_LEAVE: Duration = ROUTER_SHUTDOWN.saturating_add(RENDEZVOUS_CLOSE.saturating_mul(3));

/// The steps of `Loop::finish` that [`NODE_LEAVE`] waits for after the `Left` propagation: the leave of the network
/// and the wait for the locks folder.
const FINISH_BOUND: Duration = NETWORK_LEAVE.saturating_add(LOCKS_FOLDER_END_WAIT);

/// How long the retire of a replaced run may take: its `Left` propagation and its leave of the network, plus
/// headroom. The run answers nobody in that time.
pub const RUN_RETIRE: Duration = LEFT_PROPAGATION
    .saturating_add(NETWORK_LEAVE)
    .saturating_add(Duration::from_secs(2));

const _: () = assert!(
    NODE_LEAVE.as_millis() >= LEFT_PROPAGATION.as_millis() + FINISH_BOUND.as_millis(),
    "NODE_LEAVE must cover the Left propagation and the steps of Loop::finish"
);

const _: () = assert!(
    NODE_LEAVE.as_millis() == RUN_RETIRE.as_millis() + LOCKS_FOLDER_END_WAIT.as_millis(),
    "NODE_LEAVE and RUN_RETIRE must count the same steps of Loop::leave_network"
);

/// The longest that the end of a daemon waits for the locks folder of its runtime base before it removes its files. A
/// start or the end of another daemon holds the folder for a few file steps only. Past the wait the files stay, as
/// they do beside a twin. [`NODE_LEAVE`] counts this wait.
pub const LOCKS_FOLDER_END_WAIT: Duration = Duration::from_secs(2);

/// `HyParView` **active view** capacity (G): the number of direct gossip
/// neighbors (open QUIC links) each member keeps per topic. A mesh of G + 1
/// members or fewer forms a **full mesh** with nothing to shuffle, so it has
/// **zero membership churn** (and none of the per-connection-churn memory leak).
/// Past that the overlay is partial and keeps promoting and demoting peers.
///
/// The default is **16**, chosen together with D, the `WebRTC` session cap
/// (`MAX_CONNECTIONS`): the memory of a node follows both, see "Choosing G and
/// D from a memory budget" in `docs/perf/direct-peer-memory.md`. It was 64,
/// which kept meshes of up to 65 free of churn at 50 to 100 MB per node, and then 32. G is a
/// count bound only: `HyParView` still accepts a high-priority join at a full
/// view and drops a random member. A caller that does not name a cap gets this
/// default. A cap below [`MIN_MAX_CONNECTIONS`] is an error.
/// The passive (healing/shuffle) pool is derived as 2x the live view.
pub const MAX_CONNECTIONS: usize = 16;

/// The lowest cap on direct connections that the engine accepts. A lower number, `0` too, is an
/// error at setup, and the engine does not raise it.
///
/// The rule that lets a member leave the rendezvous needs [`RENDEZVOUS_RELEASE_LINKS`] member
/// links, so a node with a smaller view never leaves it. On real hosts, a cap of 2 left one end
/// with a link that the other end did not hold, for 60 s or more. The cause is not known.
pub const MIN_MAX_CONNECTIONS: usize = 8;

const _: () = assert!(
    MIN_MAX_CONNECTIONS <= MAX_CONNECTIONS && MIN_MAX_CONNECTIONS > RENDEZVOUS_RELEASE_LINKS,
    "the minimum cap is at most the default and above the release count of the rendezvous"
);

/// How often the direct-peer slot table drops the connections that are gone and
/// the peers that nothing holds. One timer per admission table, not one task
/// per connection.
pub const SLOT_SWEEP: Duration = Duration::from_secs(5);

/// How many gossip links to other members make a node let go of the
/// rendezvous. The rendezvous is where a node enters the mesh and where split
/// islands meet again; it is not a peer to hold for ever. A node below this
/// many links keeps it (or comes back to it); at this many it releases it, so
/// that the rendezvous has room for the next joiner (its direct-peer slots and
/// its gossip view are finite).
pub const RENDEZVOUS_RELEASE_LINKS: usize = 3;

/// How long a node that a peer refused at its cap leaves that peer alone, the
/// first time. Each further refusal in a row doubles it, up to
/// [`CAP_REFUSAL_COOLDOWN_MAX`]; a success resets it. A refusal at the
/// rendezvous frees up fast, so the first wait is short. A refusal at a member
/// does not: its sessions are gossip links and stay busy, so the wait grows to
/// the size that keeps the cost of a refused round (a full candidate gathering
/// on our side) low.
pub const CAP_REFUSAL_COOLDOWN: Duration = Duration::from_secs(30);

/// The longest a node leaves a peer alone after repeated refusals at its cap.
pub const CAP_REFUSAL_COOLDOWN_MAX: Duration = Duration::from_mins(5);

/// How long a node that comes back to the rendezvous stays, at least, before
/// it may let go again. The beacon introduces a visitor to the members in its
/// gossip view, and the introduction takes a few round trips; a visit shorter
/// than that would find no one.
pub const RENDEZVOUS_DWELL: Duration = Duration::from_secs(30);

/// How long a node that let go of the rendezvous on purpose waits before it wants it again, at
/// the least. Islands of a split mesh that each hold links enough have no other reason to visit the
/// rendezvous, where they meet. A node adds up to half of this from its id, so that n members cost
/// about n / period visits a minute, and not n at once. A wider spread for very large rooms is a
/// tuning choice: raise this value.
pub const RENDEZVOUS_PERIODIC_RETURN: Duration = Duration::from_mins(10);

/// The live value, after any override of [`RENDEZVOUS_PERIODIC_RETURN`]. Clamped to `>= 1 s`.
///
/// # Examples
///
/// The periodic return is always positive.
///
/// ```
/// use habilis_network_util::tuning::rendezvous_periodic_return;
/// use std::time::Duration;
///
/// assert!(rendezvous_periodic_return() > Duration::ZERO);
/// ```
#[must_use]
pub fn rendezvous_periodic_return() -> Duration {
    current()
        .rendezvous_periodic_return
        .max(Duration::from_secs(1))
}

/// How long an owed return to the rendezvous lasts. A node that is refused at
/// the rendezvous, or finds it gone, offers again for this long and then stops:
/// the owed return is a debt with an end, not a state.
pub const RENDEZVOUS_COMEBACK: Duration = Duration::from_mins(2);

/// How long the session of a lane peer stays wanted after a frame was held for it. The offer
/// that the held frame asks for must start within this time, or the want lapses. A frame that stays
/// parked after the want lapsed does not mark the peer again by itself: the next send to the peer
/// does.
pub const LANE_WANTED: Duration = Duration::from_mins(1);

/// How many bytes of one QUIC stream a node buffers for a peer that sends faster than the node
/// reads (decision D11): 16 `MiB`, the same as the window of the connection, so that one blob
/// stream can use the whole window. Far above the iroh default, and a bound all the same.
pub const QUIC_STREAM_RECEIVE_WINDOW: u32 = 16 * 1024 * 1024;

/// How many bytes of all the streams of one QUIC connection together a node buffers for a peer
/// (decision D11): 16 `MiB`. One connection cannot grow without bound, and at 100 ms of round trip
/// the window still allows about 1.3 Gbit/s.
pub const QUIC_CONNECTION_RECEIVE_WINDOW: u32 = 16 * 1024 * 1024;

/// How many bytes a node sends to a peer before the peer acknowledges them (decision D11): 16 `MiB`.
pub const QUIC_SEND_WINDOW: u64 = 16 * 1024 * 1024;

/// How long a path of a QUIC connection can carry nothing from the peer before the transport
/// abandons it. It is the time that the transport needs to leave a path that died with no signal,
/// and it is the largest value that iroh takes: iroh clamps a larger one to 15 s. Two things read
/// it. The endpoint passes it to iroh, and the wait of a send for its peer (`SEND_ANSWER_TIMEOUT`
/// of the pool) is not shorter than it, so a send that starts while its path dies is delivered when
/// the transport moves to another path, and is not given up as a failure of the peer.
pub const QUIC_PATH_IDLE_TIMEOUT: Duration = Duration::from_secs(15);

/// How long after a `Neighbor` request a node reads "no link came up" as a refusal: the longer of
/// the relink cooldown (10 s) and the probe deadline (15 s), plus 5 s. A link that comes up later
/// than this is not a reply to the request.
pub const GRAFT_REFUSED_AFTER: Duration = Duration::from_secs(20);

/// The first wait before a peer that refused a `Neighbor` request is asked again. Each refusal in
/// a row doubles it, up to [`GRAFT_BACKOFF_MAX`]. A `NeighborUp` or a new address of the peer
/// starts it over.
pub const GRAFT_BACKOFF_FIRST: Duration = Duration::from_mins(1);

/// The longest wait before a peer that keeps refusing is asked again, 15 minutes.
pub const GRAFT_BACKOFF_MAX: Duration = Duration::from_mins(15);

/// The one idle backstop of the direct connections (decision D11). The ceiling frees a place
/// when a newcomer needs it; this only closes what nobody used for a quarter of an hour, so
/// that a quiet node holds nothing for ever. It is the idle close of a pooled connection and of
/// an accepted one, and the wait before an unheld session is detached.
pub const DIRECT_IDLE_BACKSTOP: Duration = Duration::from_mins(15);

/// How long the pooled connection of a direct-path probe stays after the probe
/// ends, when no send takes it (decision D4: direct connections are on demand).
/// The graft that follows a proven path forms its gossip link inside this
/// window, and iroh keeps the proven path for the peer while any connection to
/// it is open. Longer than that, the probe connection would be a pre-warmed
/// unicast connection for a pair that never sent.
pub const PROBE_HOLD: Duration = Duration::from_secs(15);

/// Max bytes a per-member log file grows before rotating to `<file>.1`
/// (active + one backup ⇒ bounded at `2 ×` this). The `--log-max-bytes` flag
/// overrides; `0` disables rotation. Resolved by [`crate::log_config::log_max_bytes`].
///
/// `host`-only with the file sink: a browser has no log file to rotate.
#[cfg(feature = "host")]
pub const LOG_FILE_MAX_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB

/// How many slice answers this node gives one asker on one channel in one window. A pull and a page
/// request both count.
pub const DIGEST_SERVES_PER_WINDOW: usize = 8;

/// How many slice answers this node gives in all, in one window, whoever asks.
pub const DIGEST_SERVES_GLOBAL: usize = 32;

/// How many slice keys this node pulls and waits for at once, across all holders. A full store of 1024 keys
/// fits, so a round never needs more.
pub const DIGEST_PULLS_OPEN: usize = 1024;

/// The most authors that one channel of the shared state holds. It is the cap of the live roster.
pub const SLICE_AUTHORS_MAX: usize = 1024;

/// The most bytes that the encoded value of one slice can take, in `state` and in `meta` alike. The cap is low
/// on purpose: a member that needs more stores the data as a blob and puts the ticket in the value.
pub const SLICE_VALUE_MAX_BYTES: usize = 1024 * 1024;

/// The most structure units that the encoded value of one slice can hold, in `state` and in `meta` alike. A unit is
/// one `{`, `[` or `,` outside a string. The byte cap does not bound the RAM of the parsed value: a 1 `MiB` array of
/// small objects takes 87 MB (83x), and nested objects take 93 MB (97x). The parsed value takes up to 486 bytes for
/// each unit, so this cap holds the RAM of one value to about 16 MB (15x the byte cap). A real value of 20000 short
/// entries fits.
///
/// The cap is a constant of the protocol, not a setting: every member must refuse the same pointers. A change needs a
/// bump of the wire version.
pub const SLICE_VALUE_UNITS_MAX: usize = 32 * 1024;

/// The length of the window of the serve budget.
pub const DIGEST_SERVE_WINDOW: Duration = Duration::from_secs(5);

/// The length of the window of the chunk serve budget.
pub const CHUNK_SERVE_WINDOW: Duration = Duration::from_secs(5);

/// How many chunk answers this node gives one asker in one window. A map and a chunk both count. A value at
/// the cap has 16 chunks and a map, so one asker takes about 2 such values in a window.
pub const CHUNK_SERVES_PER_WINDOW: usize = 40;

/// How many times a fetch waits one window of the chunk serve budget and asks again for a chunk, when every holder
/// gives the absent answer after a holder gave the map. The holder has the value, so the absent answer is its
/// budget. 4 fetches of a value at the cap take 2 windows of one holder.
pub const CHUNK_BUSY_WAITS: usize = 3;

/// How many chunk answers this node gives in all, in one window, whoever asks.
pub const CHUNK_SERVES_GLOBAL: usize = 160;

/// How long one stream of the chunk protocol can take, from the request to the end of the answer. A stalled
/// asker or a stalled event loop does not hold the stream longer.
pub const CHUNK_STREAM_TIMEOUT: Duration = Duration::from_secs(10);

/// How many streams of the chunk protocol one endpoint can have open at once.
pub const CHUNK_STREAMS_PER_PEER: usize = 4;

/// How many chunk requests wait for the event loop. A request over the cap gets the absent answer.
pub const CHUNK_INBOX_CAP: usize = 64;

/// How many values this node fetches at once. A pointer past the cap waits for a fetch to end.
pub const CHUNK_FETCHES_MAX: usize = 4;

/// The bytes of chunks that this node holds for the slices of all members, in both channels. A value that would take
/// the held bytes past it is not fetched, and its author keeps showing the last complete version. The chunks that no
/// slice names are swept at once, so they never count.
pub const CHUNK_STORE_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// How many holders one fetch can ask: the author first, then the members that this node knows.
pub const CHUNK_SOURCES_MAX: usize = 4;

/// How long this node waits before it asks again for a value that no holder gave.
pub const CHUNK_FETCH_RETRY: Duration = Duration::from_secs(5);

/// How long this node waits before it asks again for a value that came whole but that it refused: it does not open,
/// is not an object, or holds the reserved key. The author is wrong, so the wait is long.
pub const CHUNK_FETCH_REFUSED_RETRY: Duration = Duration::from_secs(60);

/// How long a node waits after it sees a digest that differs from its own, before it asks for the pages.
/// The live frames in flight land during this delay, so most differences end with no request.
pub const DIGEST_SETTLE: Duration = Duration::from_secs(1);

/// The random part of the settle delay: each mismatch waits `DIGEST_SETTLE` plus up to this, so the peers
/// that see the same difference do not all ask at once.
pub const DIGEST_SETTLE_JITTER: Duration = Duration::from_millis(500);

/// How often the digest round checks its differences and sends its page requests, so a settle that ends is acted on at once.
pub const DIGEST_ROUND_TICK: Duration = Duration::from_millis(250);

#[cfg(test)]
mod relay_times_tests {
    use std::time::Duration;

    use super::{Tuning, relay_times};

    /// The getters say that each time is positive, and the builders and the public fields accept
    /// `Duration::ZERO`. A zero liveness interval reads with no delay, and a zero return hold lets
    /// the first successful round qualify, so the getters hold a floor of 1 ms.
    #[test]
    fn a_zero_relay_time_reads_as_the_floor() {
        let mut zero: Tuning = Tuning::default();
        zero = zero.relay_liveness_interval(Duration::ZERO);
        zero = zero.relay_return_probe_interval(Duration::ZERO);
        zero = zero.relay_return_hold(Duration::ZERO);
        zero = zero.relay_reprobe_backoff_max(Duration::ZERO);
        zero = zero.relay_home_settle(Duration::ZERO);

        let times = relay_times(&zero);

        let floor = Duration::from_millis(1);
        assert_eq!(times.liveness_interval, floor, "the liveness interval");
        assert_eq!(
            times.return_probe_interval, floor,
            "the return probe interval"
        );
        assert_eq!(times.return_hold, floor, "the return hold");
        assert_eq!(times.reprobe_backoff_max, floor, "the backoff cap");
        assert_eq!(times.home_settle, floor, "the home settle");
    }

    /// A cap below the base interval would make an empty round cut the wait: an outage would
    /// probe more often, not less. The cap is at least the base interval.
    #[test]
    fn the_backoff_cap_is_at_least_the_return_probe_interval() {
        let mut tuning: Tuning = Tuning::default();
        tuning = tuning.relay_return_probe_interval(Duration::from_mins(1));
        tuning = tuning.relay_reprobe_backoff_max(Duration::from_secs(1));

        let times = relay_times(&tuning);

        assert_eq!(
            times.reprobe_backoff_max,
            Duration::from_mins(1),
            "a cap below the base interval is raised to it"
        );
    }

    /// The defaults and any positive override pass through: the progression from 1 minute to 5
    /// minutes stays.
    #[test]
    fn a_positive_relay_time_is_kept() {
        let times = relay_times(&Tuning::default());

        let defaults = Tuning::default();
        assert_eq!(
            times.liveness_interval, defaults.relay_liveness_interval,
            "the liveness interval of the defaults"
        );
        assert_eq!(
            times.return_probe_interval, defaults.relay_return_probe_interval,
            "the return probe interval of the defaults"
        );
        assert_eq!(
            times.return_hold, defaults.relay_return_hold,
            "the return hold of the defaults"
        );
        assert_eq!(
            times.reprobe_backoff_max, defaults.relay_reprobe_backoff_max,
            "the backoff cap of the defaults"
        );
        assert_eq!(
            times.home_settle, defaults.relay_home_settle,
            "the home settle of the defaults"
        );
    }
}

#[cfg(test)]
mod getter_tests {
    use std::time::Duration;

    use super::{
        CHUNK_STORE_BUDGET_BYTES, QUIC_CONNECTION_RECEIVE_WINDOW, QUIC_SEND_WINDOW,
        QUIC_STREAM_RECEIVE_WINDOW, SLICE_VALUE_MAX_BYTES, SLICE_VALUE_UNITS_MAX,
    };

    /// One mebibyte.
    const MIB: u64 = 1024 * 1024;

    /// Every time that the engine reads is a real span: a getter that gave the default of a `Duration`, which is zero, would make
    /// a timer fire at once.
    #[test]
    fn every_time_getter_gives_a_positive_span() {
        let _guard = ::habilis_network_test_tracing::init();
        let spans = [
            ("backfill_interval", super::backfill_interval()),
            ("alive_timeout", super::alive_timeout()),
            ("sweep_interval", super::sweep_interval()),
            ("cohost_grace", super::cohost_grace()),
            ("ping_window", super::ping_window()),
            ("ppid_watch_interval", super::ppid_watch_interval()),
            ("heal_interval", super::heal_interval()),
            ("silent_partition_after", super::silent_partition_after()),
            ("heal_stall_threshold", super::heal_stall_threshold()),
            ("starvation_threshold", super::starvation_threshold()),
            ("advertise_interval", super::advertise_interval()),
            ("directory_expiry", super::directory_expiry()),
            (
                "rendezvous_periodic_return",
                super::rendezvous_periodic_return(),
            ),
        ];
        for (name, span) in spans {
            assert!(span > Duration::ZERO, "{name} is zero");
        }
    }

    /// The test-only switches are off unless a test turns them on.
    #[test]
    fn the_test_only_switches_are_off_by_default() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            !super::topic_mdns_only_for_test(),
            "the mdns-only topic switch is on"
        );
        assert!(
            !super::directory_private_for_test(),
            "the private directory switch is on"
        );
    }

    /// The sizes that are rules of the protocol or of the budget of a node, written out in bytes: a change of one is a decision, and
    /// no arithmetic slip may make it.
    #[test]
    fn the_byte_limits_are_the_documented_sizes() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            u64::from(QUIC_STREAM_RECEIVE_WINDOW),
            16 * MIB,
            "the stream window is 16 MiB"
        );
        assert_eq!(
            u64::from(QUIC_CONNECTION_RECEIVE_WINDOW),
            16 * MIB,
            "the connection window is 16 MiB"
        );
        assert_eq!(QUIC_SEND_WINDOW, 16 * MIB, "the send window is 16 MiB");
        assert_eq!(
            SLICE_VALUE_MAX_BYTES,
            1 << 20,
            "a slice value is 1 MiB at most"
        );
        assert_eq!(
            SLICE_VALUE_UNITS_MAX,
            32 * 1024,
            "a slice value has 32768 units at most"
        );
        assert_eq!(
            CHUNK_STORE_BUDGET_BYTES,
            256 * MIB,
            "the chunk store holds 256 MiB"
        );
    }

    /// The log file rotates at `10 MiB`, so the logs of a member take at most twice that on disk.
    #[cfg(feature = "host")]
    #[test]
    fn the_log_file_rotates_at_ten_mebibytes() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            super::LOG_FILE_MAX_BYTES,
            10 * MIB,
            "the log file cap is 10 MiB"
        );
    }
}
