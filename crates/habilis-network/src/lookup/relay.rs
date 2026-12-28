//! The relay leg of the lookup layer: the default **relay list** (our
//! own relays), how a [`RelayChoice`] maps to an iroh [`RelayMode`] of one rung, the
//! deterministic "first rung that answers" selection of the beacon with its return rounds,
//! and the home of a member, the fastest rung that accepts it.
//!
//! Why a list (vs a single pinned relay, or iroh's latency-pick over
//! the set): the cold-join bootstrap needs every member to meet at the
//! *same* relay, and iroh does not reliably race multiple relay
//! candidates in an `EndpointAddr`. So members agree on a fixed order
//! and the beacon takes the first rung that answers — under equal relay
//! visibility that is a global function, so every beacon converges on the
//! same rung. The public analog of the private loopback-port ladder
//! (`beacon::RendezvousParams::bind_ports`).
//!
//! A member picks its own home, because its address names it, so members on
//! different rungs reach each other. It chooses before it connects, from a
//! measurement that one process makes once (`speed_book`), so that its address names no relay that
//! it leaves at once. It measures again when its relay fails, and one that moves for speed
//! ([`HomePolicy::FollowFastest`](crate::lookup::HomePolicy)) also every
//! [`RELAY_SPEED_MAX_AGE`] (with jitter). It has no return rounds (`peer_follower`). Two limits: the age of a result is read from a clock that
//! stops while a macOS machine sleeps, so a result can count as fresh for that
//! much awake time after a sleep; and a member that no relay accepts has only
//! mDNS and the DHT.

use std::future;
#[cfg(test)]
mod client_identity_tests;
mod default_relay;
mod peer_follower;
mod relay_path;
mod return_watch;
mod rung_decision;
mod rung_follower;
mod rung_refresh;
mod rung_speed;
mod speed_book;
mod stoppable_task;

#[cfg(test)]
use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::slice;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::future as future_util;
use futures_util::stream::FuturesUnordered;
use iroh::defaults::DEFAULT_RELAY_QUIC_PORT;
use iroh::endpoint::{RelayStatus, presets};
use iroh::{Endpoint, NetReportConfig, RelayConfig, RelayMap, RelayMode, RelayUrl, Watcher};
use tokio::sync::{mpsc, watch};

pub use default_relay::DefaultRelay;
pub use habilis_network_iroh_webrtc_transport::{
    ClientIdentity, InvalidClientIdentity, set_client_identity,
};
use peer_follower::{Freshness, Jitter, PeerFollower};
pub use relay_path::RelayPath;
pub(crate) use rung_decision::{Generation, RungChange, RungDecision};
use rung_follower::RungFollower;
pub(crate) use rung_refresh::RungRefresh;
use rung_speed::{RungSpeed, by_speed};
use speed_book::Window;
#[cfg(feature = "iroh-test-utils")]
pub(super) use speed_book::forget as forget_speeds;
pub(crate) use stoppable_task::StoppableTask;

use habilis_network_iroh_webrtc_transport as webrtc_transport;

use crate::lookup::HomePolicy;
use crate::protocol::meshes::RelayChoice;
use crate::util::jitter::Spread;
use crate::util::tuning::{
    self, RELAY_KEPT_PROBE, RELAY_LIVENESS_FAILS_TO_EVICT, RELAY_MEASUREMENT_WINDOWS,
    RELAY_REPROBE_BACKOFF_MAX, RELAY_REPROBE_BACKOFF_MIN, RELAY_RUNG_PROBE, RELAY_RUNG_STAGGER,
    RELAY_SPEED_GRACE, RELAY_SPEED_MAX_AGE,
};
use n0_future::time::Instant;
use n0_future::{task as n0future_task, time as n0future_time};

/// The default relay **list** — the relays of the project, in fixed
/// preference order. The beacon homes on the first reachable rung
/// (`select_bootstrap_rung`) and the joiner pre-registers
/// `rendezvous_id` at that same rung — `EndpointAddr::new(rendezvous_id)
/// .with_relay_url(rung)` — for a **zero-address-lookup** relay-direct
/// dial: a creator-independent bootstrap that needs no address lookup to
/// reach the rendezvous.
///
/// Every rung is a relay of ours, 1 URL for each relay host and path. That must
/// stay so: iroh opens one relay session per URL, a dial to a peer homed on
/// another rung opens a session on that rung too, and a relay drops the older
/// session of an endpoint id, so 2 URLs of one relay process make an endpoint
/// drop its own session.
///
/// Every rung is direct: it answers QUIC address discovery, so a member homed on
/// it learns its public address. A rung behind a tunnel answers none, because the
/// tunnel carries no UDP: give it [`RelayPath::Tunnel`], or an endpoint that asks
/// it waits 3 s for its first net report.
///
/// The public relays of n0 are not here: they are for development and tests,
/// and their limits are not ours to set. The list is hardcoded, so members on
/// different iroh versions still agree on the *same* one. Keep rung 0 the same
/// across releases: a joiner looks for the rendezvous there first.
///
/// A member leaves out a relay that is not on its own list. The list is not on
/// the wire, so all nodes of a mesh must have the same one: a change of it is a
/// breaking change.
pub const DEFAULT_RELAY_LIST: &[DefaultRelay] = &[
    // No trailing-dot FQDN on any rung. Safari rejects the certificate of a
    // dotted host, so a browser member could reach none of them.
    DefaultRelay {
        url: "https://nyc-relay1.agent-habilis.com/",
        path: DIRECT,
    },
    DefaultRelay {
        url: "https://ams-relay1.agent-habilis.com/",
        path: DIRECT,
    },
    DefaultRelay {
        url: "https://sfo-relay1.agent-habilis.com/",
        path: DIRECT,
    },
];

/// The path of a direct rung of the default list: QUIC address discovery on the default port.
const DIRECT: RelayPath = RelayPath::Direct {
    qad_port: DEFAULT_RELAY_QUIC_PORT,
};

/// The relay config of each rung of the default list, parsed once.
static DEFAULT_RELAY_LIST_CONFIGS: LazyLock<Vec<RelayConfig>> = LazyLock::new(|| {
    DEFAULT_RELAY_LIST
        .iter()
        .map(|rung| {
            let url: RelayUrl = rung
                .url()
                .parse()
                .expect("DEFAULT_RELAY_LIST entries are valid relay URL constants");
            config_with_qad(url, rung.path().qad_port())
        })
        .collect()
});

/// The URLs of the default list, in order. `RelayUrl` clones are `Arc`-backed (cheap).
static DEFAULT_RELAY_LIST_URLS: LazyLock<Vec<RelayUrl>> = LazyLock::new(|| {
    DEFAULT_RELAY_LIST_CONFIGS
        .iter()
        .map(|config| config.url.clone())
        .collect()
});

/// Resolve a [`RelayChoice`] into the ordered relay **list**:
/// `Disabled` ⇒ empty (no relay), `Pinned` ⇒ the default list
/// ([`DEFAULT_RELAY_LIST`]: our own relays), `Custom` ⇒ the operator list (`--relay a,b,c`, order
/// preserved). The beacon homes on, and the joiner pre-registers at, the
/// first reachable rung (`select_bootstrap_rung`) — the beacon leg of
/// `peer_relay_mode` and `daemon::setup::register_rendezvous` must agree or
/// the relay-direct bootstrap dial finds nothing.
///
/// # Examples
///
/// A disabled relay choice has no relay on its list.
///
/// ```
/// use habilis_network::net::relay_list;
/// use habilis_network::protocol::meshes::RelayChoice;
///
/// assert_eq!(relay_list(&RelayChoice::Disabled).count(), 0);
/// ```
pub fn relay_list(choice: &RelayChoice) -> impl Iterator<Item = RelayUrl> {
    let rungs = match choice {
        RelayChoice::Pinned => DEFAULT_RELAY_LIST_URLS.clone(),
        RelayChoice::Custom(list) => list.clone(),
        RelayChoice::Disabled | _ => Vec::new(),
    };
    rungs.into_iter()
}

/// The relay config of one rung, with the QUIC address discovery that the relay answers. An
/// endpoint that asks a relay for QUIC address discovery that it does not answer holds its first
/// net report until the 3 s probe timeout of iroh, and has no home relay until then.
///
/// The setting belongs to the relay, so it follows the URL: a rung of the default list takes its
/// [`RelayPath`] wherever a list names it, a one-rung custom list of the beacon too. A custom
/// list is URLs only, on the wire and in the API, so a custom rung that the default list does
/// not name takes the rule of its scheme. An `https://` rung asks for QUIC address discovery on
/// the default port. An `http://` rung has no TLS, and QUIC needs TLS, so it asks for none.
///
/// Every relay config of the engine comes from here, so each rung of ours carries the identity of the
/// process. The parsed list holds none, because the app can set it later.
fn rung_config(url: &RelayUrl) -> RelayConfig {
    if let Some(config) = DEFAULT_RELAY_LIST_CONFIGS
        .iter()
        .find(|config| config.url == *url)
    {
        return webrtc_transport::with_client_identity(config.clone());
    }
    #[cfg(test)]
    if let Some(port) = test_qad_port(url) {
        return webrtc_transport::with_client_identity(config_with_qad(url.clone(), Some(port)));
    }
    let qad_port = (url.scheme() == "https").then_some(DEFAULT_RELAY_QUIC_PORT);
    webrtc_transport::with_client_identity(config_with_qad(url.clone(), qad_port))
}

/// Relays of a test that ask for QUIC address discovery on a port where nothing answers, as a
/// relay does from a network that blocks UDP.
#[cfg(test)]
static TEST_QAD_PORTS: parking_lot::Mutex<Vec<(RelayUrl, u16)>> =
    parking_lot::Mutex::new(Vec::new());

#[cfg(test)]
fn test_qad_port(url: &RelayUrl) -> Option<u16> {
    let ports = TEST_QAD_PORTS.lock();
    ports
        .iter()
        .find(|(asked, _)| asked == url)
        .map(|(_, port)| *port)
}

/// The relay config of `url`, with QUIC address discovery on `qad_port`, or none. The QUIC config
/// of iroh has no public constructor here, so the port is set on the one that `RelayConfig::from`
/// makes.
fn config_with_qad(url: RelayUrl, qad_port: Option<u16>) -> RelayConfig {
    let mut config = RelayConfig::from(url);
    let template = config.quic.take();
    config.quic = qad_port.and_then(|port| {
        template.map(|mut quic| {
            quic.port = port;
            quic
        })
    });
    config
}

/// The relay mode of an endpoint homed on `rung` alone, or with no relay. An endpoint never holds 2
/// rungs in its map: iroh homes on the relay with the lowest latency, not on the first one.
fn one_rung_mode(rung: Option<&RelayUrl>) -> RelayMode {
    let Some(rung) = rung else {
        tracing::debug!("relay disabled (not in the lookup allowlist)");
        return RelayMode::Disabled;
    };
    tracing::debug!(relay = %rung, "endpoint homed on one relay rung");
    RelayMode::Custom([rung_config(rung)].into_iter().collect())
}

/// The relay mode of a peer endpoint, and the list that it chooses its home from.
///
/// iroh homes on the relay with the lowest latency and ignores the order of the map, so a map
/// that holds the whole list does not make any relay the home. It also keeps a full relay as the
/// home, with no connection, because a full relay still answers the latency probe. So a peer homes
/// on one rung, alone in its map, and the engine picks it. With 2 rungs or more the endpoint binds
/// with an empty map, so that it has no address by a relay, and [`Endpoint::online`] does not
/// resolve, before [`Homing::follow`] puts in the chosen one. A ticket that is minted once the
/// endpoint is online then names the relay that it stays on. A one-rung list has no choice to make,
/// and an empty one has no relay: neither gets a [`Homing`]. The beacon homes on its rung through a
/// one-rung list.
pub(super) fn peer_relay_mode(choice: &RelayChoice) -> (RelayMode, Option<Homing>) {
    let list: Vec<RelayUrl> = relay_list(choice).collect();
    if list.len() < 2 {
        return (one_rung_mode(list.first()), None);
    }
    // No relay yet: `Homing` puts in the one that it chooses.
    (RelayMode::Custom(RelayMap::empty()), Some(Homing { list }))
}

/// The list that a peer endpoint chooses its home from.
#[derive(Debug)]
pub(super) struct Homing {
    list: Vec<RelayUrl>,
}

/// The times of a member that follows its list, as parameters so that a test runs it in seconds.
#[derive(Debug, Clone, Copy)]
struct HomingTimes {
    /// The window of one probe of a rung.
    probe: Duration,
    /// How often the member reads the liveness of its rung.
    interval: Duration,
    /// How often a member on a later rung probes the rungs below it, while one of them answers.
    return_every: Duration,
    /// The longest wait between 2 return rounds that found no lower rung.
    return_backoff_max: Duration,
    /// How long a lower rung must answer every probe round before the member returns to it.
    return_hold: Duration,
    /// How long a move in place waits for the new relay to become the home, before a read of it
    /// can count as a failure.
    settle: Duration,
    /// How often a peer endpoint measures the speeds of its list again, and for how long a
    /// measurement of the process stays good.
    remeasure: Duration,
    /// How much the waits before the measurements of a peer endpoint vary.
    jitter: Jitter,
}

impl HomingTimes {
    /// The times of a real member: the process tuning, so that a test of the whole daemon can set
    /// them short. They are read once, when a follower starts, so
    /// [`tuning::init`] must run before any monitor starts.
    fn live() -> Self {
        Self {
            probe: RELAY_RUNG_PROBE,
            interval: tuning::relay_liveness_interval(),
            return_every: tuning::relay_return_probe_interval(),
            return_backoff_max: tuning::relay_reprobe_backoff_max(),
            return_hold: tuning::relay_return_hold(),
            settle: tuning::relay_home_settle(),
            remeasure: RELAY_SPEED_MAX_AGE,
            jitter: Jitter::LIVE,
        }
    }
}

impl Homing {
    /// Home on the fastest rung of the list, and follow it until the endpoint closes
    /// ([`follow_peer`]). The endpoint swaps its own relay map in place, because a peer endpoint
    /// cannot be rebuilt under its owner.
    pub(super) fn follow(self, endpoint: Endpoint, policy: HomePolicy) {
        drop(self.follow_with(endpoint, policy, HomingTimes::live()));
    }

    /// [`Self::follow`] with its times as parameters. It returns the task, which ends when the
    /// endpoint closes. Only the home of this member changes: the beacon keeps the order of the
    /// list, because a joiner that knows only the mesh id looks for it there. The address of a
    /// member names its home, so members on different rungs reach each other.
    fn follow_with(
        self,
        endpoint: Endpoint,
        policy: HomePolicy,
        times: HomingTimes,
    ) -> n0future_task::JoinHandle<()> {
        n0future_task::spawn(async move {
            let Some(rung) = first_accepting_home(&endpoint, &self.list, times).await else {
                return;
            };
            follow_peer(&endpoint, &self.list, rung, policy, times).await;
        })
    }
}

/// The rung that `speeds` puts first, with `first` as the current home, or `first` when no rung
/// answered.
fn first_home(speeds: Option<&[RungSpeed<RelayUrl>]>, first: &RelayUrl) -> RelayUrl {
    let measured = speeds.unwrap_or_default();
    if measured.iter().all(|speed| speed.took.is_none()) {
        return first.clone();
    }
    let order = by_speed(measured, first);
    order.into_iter().next().unwrap_or_else(|| first.clone())
}

/// Put the first home in the relay map of `endpoint`, and return it. A kept choice can be minutes
/// old, so a probe asks its relay beside the insert, whose home can take seconds: it waits for
/// QUIC address discovery, and the probe asks for none. A relay that turns the probe away and has
/// not connected `endpoint` leaves the map before anything can resolve on it, the result serves
/// nobody else, and the endpoint takes the choice of a new one. A relay that connects `endpoint`
/// while it leaves goes back. What is left: a status that is overwritten before this task is
/// polled is missed. `None` once the endpoint closes.
async fn first_accepting_home(
    endpoint: &Endpoint,
    list: &[RelayUrl],
    times: HomingTimes,
) -> Option<RelayUrl> {
    let kept_since = Instant::now().checked_sub(times.remeasure);
    let kept = speed_book::has_kept(list, kept_since);
    let rung = choose_home(endpoint, list, kept_since, times.probe).await?;
    let tried = Instant::now();
    insert_home(endpoint, &rung).await;
    if !kept || kept_home_stands(endpoint, &rung, times.probe).await? {
        return Some(rung);
    }
    let mut status = endpoint.home_relay_status(); // Watched from before the removal.
    let replace = async {
        // The first poll takes the relay out of the map, with no await after the check above.
        endpoint.remove_relay(&rung).await;
        speed_book::distrust(list, tried);
        // A measurement that another endpoint started since then serves as well.
        choose_home(endpoint, list, Some(tried), times.probe).await
    };
    let next = tokio::select! {
        biased;
        true = wait_for_home_connection(&mut status, &rung) => rung.clone(),
        next = replace => next?,
    };
    insert_home(endpoint, &next).await;
    Some(next)
}

/// Put `rung` in the relay map of `endpoint`, which makes it the home.
async fn insert_home(endpoint: &Endpoint, rung: &RelayUrl) {
    let config = Arc::new(rung_config(rung)); // The relay actor of iroh shares it.
    endpoint.insert_relay(rung.clone(), config).await;
}

/// Whether the kept home of `endpoint` is one to stay on: its relay accepts a probe, or has
/// already connected the endpoint, as an almost full one that refuses new clients has. The
/// endpoints that ask at once share one probe, as they share a measurement of a list. `None` once
/// the endpoint closes.
async fn kept_home_stands(endpoint: &Endpoint, rung: &RelayUrl, probe: Duration) -> Option<bool> {
    let within = probe.min(RELAY_KEPT_PROBE);
    let since = Instant::now().checked_sub(within);
    let alone = slice::from_ref(rung);
    let speeds = measurement(alone, within, since, Window::Accepts, endpoint).await;
    if endpoint.is_closed() {
        return None;
    }
    let speeds = speeds.unwrap_or_default();
    let accepted = speeds.iter().any(|speed| speed.took.is_some());
    Some(accepted || home_connected(&endpoint.home_relay_status().get(), rung))
}

/// The fastest rung of `list` that accepted a relay connection, by [`by_speed`] from the first
/// one, or the first one when none did. A result of the process that started at `not_before` or
/// later serves at once. `None` once the endpoint closes.
async fn choose_home(
    endpoint: &Endpoint,
    list: &[RelayUrl],
    not_before: Option<Instant>,
    probe: Duration,
) -> Option<RelayUrl> {
    let first = list.first()?;
    let speeds = measurement(list, probe, not_before, Window::Short, endpoint).await;
    if endpoint.is_closed() {
        return None;
    }
    let chosen = first_home(speeds.as_deref(), first);
    tracing::info!(target: "habilis_network::lookup", relay = %chosen, "peer endpoint homes on a relay rung");
    Some(chosen)
}

/// The result of a running measurement, once it ends.
type Speeds = Option<Vec<RungSpeed<RelayUrl>>>;

/// A measurement in flight, held beside the liveness reads.
type Measurement = Pin<Box<dyn Future<Output = Speeds> + Send>>;

/// The speeds of `list` as measured at `not_before` or later, until `endpoint` closes.
fn measurement(
    list: &[RelayUrl],
    probe: Duration,
    not_before: Option<Instant>,
    window: Window,
    endpoint: &Endpoint,
) -> Measurement {
    let list = list.to_vec();
    let endpoint = endpoint.clone();
    Box::pin(async move {
        let ended = async {
            let _closed = endpoint.closed().await;
        };
        // A probe whose `bind` or `close` hangs would leave the follower running for ever, and a
        // failed home would never be left.
        let speeds = speed_book::speeds(&list, probe, not_before, window, ended);
        bounded(probe, speeds).await
    })
}

/// The result of `speeds`, or no speeds when it takes too long with probes of `probe`.
async fn bounded(probe: Duration, speeds: impl Future<Output = Speeds>) -> Speeds {
    let most = probe.saturating_mul(RELAY_MEASUREMENT_WINDOWS);
    n0future_time::timeout(most, speeds).await.ok().flatten()
}

/// The result of the measurement in flight, once it ends. Never resolves without one.
async fn finished(measuring: &mut Option<Measurement>) -> Speeds {
    let Some(running) = measuring.as_mut() else {
        return future::pending().await;
    };
    let speeds = running.await;
    *measuring = None;
    speeds
}

/// Follow the home of a peer endpoint on `rung` until the endpoint closes: read its liveness,
/// measure the list when [`PeerFollower`] says, and move the home by the result. The reads go on
/// while a measurement runs.
async fn follow_peer(
    endpoint: &Endpoint,
    list: &[RelayUrl],
    rung: RelayUrl,
    policy: HomePolicy,
    times: HomingTimes,
) {
    let mut status = endpoint.home_relay_status();
    let Some(connected) = connected_within(endpoint, &mut status, &rung, times.probe, None).await
    else {
        return;
    };
    let spread = || Spread::new(rand::Rng::random_range(&mut rand::rng(), -1.0..=1.0));
    let mut follower = PeerFollower::new(rung, times, policy, connected, Instant::now(), spread());
    let mut measuring: Option<Measurement> = None;
    loop {
        if let Some(freshness) = follower.measure(Instant::now()) {
            let not_before = match freshness {
                Freshness::MaxAge(age) => Instant::now().checked_sub(age),
                Freshness::Recent { after, max_age } => {
                    Instant::now().checked_sub(max_age).max(Some(after))
                }
                Freshness::Since(time) => Some(time),
            };
            let window = freshness.window();
            measuring = Some(measurement(list, times.probe, not_before, window, endpoint));
        }
        let until_wake = follower.wake_at().saturating_duration_since(Instant::now());
        tokio::select! {
            biased;
            _closed = endpoint.closed() => {
                // The measurement sees the close, and ends once its probes are closed.
                if let Some(running) = measuring {
                    drop(running.await);
                }
                return;
            }
            speeds = finished(&mut measuring) => {
                let from = follower.rung().clone();
                tracing::debug!(target: "habilis_network::lookup", relay = %from, "peer endpoint read the speeds of its list");
                let verdict = follower.measured(speeds.as_deref(), Instant::now(), spread());
                #[cfg(test)]
                if verdict.after_failure {
                    note_walk_ended();
                }
                if let Some(next) = verdict.next
                    && !endpoint.is_closed()
                {
                    let kind = if verdict.after_failure { "next" } else { "fastest" };
                    move_peer(endpoint, &from, &next, kind).await;
                }
            }
            () = n0future_time::sleep(until_wake) => {
                if follower.read_due(Instant::now()) {
                    let up = home_connected(&status.get(), follower.rung());
                    follower.read(up, probes_answer(endpoint), Instant::now(), spread());
                }
            }
        }
    }
}

/// Whether `endpoint` connects to `rung` within `probe`. `None` once the follower ends.
async fn connected_within(
    endpoint: &Endpoint,
    status: &mut impl Watcher<Value = Vec<RelayStatus>>,
    rung: &RelayUrl,
    probe: Duration,
    stop: Option<&watch::Receiver<()>>,
) -> Option<bool> {
    tokio::select! {
        connected = n0future_time::timeout(probe, wait_for_home_connection(status, rung)) => {
            Some(matches!(connected, Ok(true)))
        }
        () = ended(endpoint, stop) => None,
    }
}

/// Move the home of a peer endpoint from `rung` to `next`, and log why.
async fn move_peer(endpoint: &Endpoint, rung: &RelayUrl, next: &RelayUrl, kind: &str) {
    tracing::info!(target: "habilis_network::lookup", from = %rung, to = %next, kind, "peer endpoint moves to another relay rung");
    move_relay_in_place(endpoint, rung, next).await;
}

/// The beacon, and how it says what its follower picked. A return to a lower rung moves the relay
/// of the beacon in place, tells the event loop, and keeps following: the beacon serves on, and a
/// joiner reaches it by either rung until the old one is gone. A walk after the rung failed
/// publishes the rung. The event loop sheds the beacon and claims a new one on it, with a new
/// follower, so this one ends.
#[derive(Debug, Clone, Copy)]
struct Mover<'tx> {
    rung_tx: &'tx mpsc::UnboundedSender<RungDecision>,
    generation: Generation,
}

/// Why a follower moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MoveKind {
    /// The walk after a failed rung picked the next rung.
    Next,
    /// A lower rung answered every return round for the hold.
    Lower,
}

impl MoveKind {
    /// The name of the move in the log.
    const fn name(self) -> &'static str {
        match self {
            Self::Next => "next",
            Self::Lower => "lower",
        }
    }
}

/// Follow the list from `rung` for a beacon, until the endpoint closes or `stop`'s sender is
/// dropped.
///
/// A rung is alive when the status of the home relay says that the relay connection is up, and,
/// off the browser, the net report of iroh still has a preferred relay. Neither signal is enough
/// alone. A relay that answers its HTTP probe and refuses the relay connection can keep a preferred
/// relay but has no connection. A relay that dies keeps its connection in the status for minutes,
/// and the probes of the net report find it dead. A browser has no net report, so the status alone
/// decides there. A rung that has not connected when the probe time of a rung ends counts as dead
/// at once. A later read counts one failure per interval. After [`RELAY_LIVENESS_FAILS_TO_EVICT`]
/// failures in a row, the beacon walks the list.
///
/// A walk that finds no rung (a full outage: a sleep, Wi-Fi off) keeps the beacon on its rung. The next failed reads walk again, and the first rung that comes back
/// wins. The beacon is not demoted to no relay: that would drop its endpoint and wait out the
/// backoff of the relay-less monitor (30 s to 5 min) after the outage, while the members stay. The
/// rendezvous address names every rung, so a beacon on its dead rung costs a joiner nothing.
///
/// On a later rung, the beacon probes the rungs below it each [`RELAY_RETURN_PROBE_INTERVAL`](tuning::RELAY_RETURN_PROBE_INTERVAL), in a
/// task beside the liveness reads, so a slow round never holds back a read. It returns to the
/// lowest rung that answered every round for [`RELAY_RETURN_HOLD`](tuning::RELAY_RETURN_HOLD). A round that finds no lower
/// rung doubles the wait to the next round, up to [`RELAY_REPROBE_BACKOFF_MAX`].
async fn follow_rung(
    endpoint: &Endpoint,
    list: &[RelayUrl],
    rung: RelayUrl,
    times: HomingTimes,
    mover: Mover<'_>,
    stop: Option<&watch::Receiver<()>>,
) {
    let mut status = endpoint.home_relay_status();
    let Some(connected_at_start) =
        connected_within(endpoint, &mut status, &rung, times.probe, stop).await
    else {
        return;
    };
    let mut follower = RungFollower::new(list, rung, times, connected_at_start, Instant::now());
    let mut round: Option<ReturnRound> = None;
    // After a move in place the old relay stays the home until the new one connects, so a read of
    // the new rung finds it not connected for a while. Those reads count as alive, until the new
    // rung is the home or the settle time ends.
    let mut settling_until: Option<Instant> = None;
    loop {
        if let Some(walk) = follower.walk_due() {
            cancel_round(&mut round).await;
            let selected = walk_until_ended(endpoint, stop, |walk_stopped| async move {
                select_bootstrap_rung(&walk, times.probe, Some(&walk_stopped)).await
            })
            .await;
            if is_ended(endpoint, stop) {
                return;
            }
            #[cfg(test)]
            note_walk_ended();
            match follower.walked(selected, Instant::now()) {
                Some(next) => {
                    let Some(next) = mover
                        .take(endpoint, follower.rung(), next, MoveKind::Next)
                        .await
                    else {
                        return;
                    };
                    follower.moved(next, Instant::now());
                    settling_until = Some(Instant::now() + times.settle);
                }
                None => {
                    tracing::info!(target: "habilis_network::lookup", relay = %follower.rung(), "the walk found no other relay rung; staying on it");
                }
            }
        }
        let until_read = follower.read_at().saturating_duration_since(Instant::now());
        match next_wake(until_read, &mut round, endpoint, stop).await {
            Wake::Read => {
                let connected = home_connected(&status.get(), follower.rung());
                if connected {
                    settling_until = None;
                }
                let settling = settling_until.is_some_and(|until| Instant::now() < until);
                let alive = (connected && probes_answer(endpoint)) || settling;
                follower.read(alive, Instant::now());
            }
            Wake::Round(answered, ended_at) => {
                if let Some(lower) = follower.round_ended(&answered, ended_at, Instant::now()) {
                    let Some(next) = mover
                        .take(endpoint, follower.rung(), lower, MoveKind::Lower)
                        .await
                    else {
                        return;
                    };
                    follower.moved(next, Instant::now());
                    settling_until = Some(Instant::now() + times.settle);
                }
            }
            Wake::Ended => {
                cancel_round(&mut round).await;
                return;
            }
        }
        if let Some(below) = follower.round_due(Instant::now()) {
            round = Some(ReturnRound::spawn(below, times.probe));
        }
    }
}

/// What the follower waited for between 2 passes of its loop.
enum Wake {
    /// The next liveness read is due.
    Read,
    /// The return round ended: the rungs that answered, and the time at which it ended.
    Round(Vec<RelayUrl>, Instant),
    /// The endpoint closed, or the stop was given.
    Ended,
}

/// Wait until a read is due, the return round ends, or the follower ends. An end wins over a round
/// that ended with it: a follower that was stopped (its beacon was shed) acts on nothing.
async fn next_wake(
    until_read: Duration,
    round: &mut Option<ReturnRound>,
    endpoint: &Endpoint,
    stop: Option<&watch::Receiver<()>>,
) -> Wake {
    tokio::select! {
        biased;
        () = ended(endpoint, stop) => Wake::Ended,
        (answered, ended_at) = round_answers(round) => Wake::Round(answered, ended_at),
        () = n0future_time::sleep(until_read) => Wake::Read,
    }
}

#[cfg(test)]
thread_local! {
    /// Tests only: how many walks of a follower ended on this thread, whatever they found. The
    /// runtime of a test is one thread, so a test reads the walks of its own followers.
    static WALKS_ENDED: Cell<usize> = const { Cell::new(0) };
}

/// Tests only: count a walk that ended, before the follower acts on what it found.
#[cfg(test)]
fn note_walk_ended() {
    WALKS_ENDED.with(|ended| ended.set(ended.get() + 1));
}

impl Mover<'_> {
    /// Take `next` in place of `rung`. Returns the rung that the follower goes on with, or `None`
    /// when the follower ends.
    async fn take(
        self,
        endpoint: &Endpoint,
        rung: &RelayUrl,
        next: RelayUrl,
        kind: MoveKind,
    ) -> Option<RelayUrl> {
        let kind_name = kind.name();
        match kind {
            MoveKind::Lower => {
                tracing::info!(target: "habilis_network::lookup", from = %rung, to = %next, kind = kind_name, "beacon moves to a lower relay rung in place");
                move_relay_in_place(endpoint, rung, &next).await;
                // No stop check after the move: if a shed stopped this monitor during it, the
                // generation of the decision is retired, and the loop ignores it.
                let _ = self.rung_tx.send(RungDecision {
                    from: Some(self.generation),
                    rung: Some(next.clone()),
                    change: RungChange::Moved,
                });
                Some(next)
            }
            MoveKind::Next => {
                tracing::info!(target: "habilis_network::lookup", from = %rung, to = %next, kind = kind_name, "beacon moves to another relay rung");
                let _ = self.rung_tx.send(RungDecision {
                    from: Some(self.generation),
                    rung: Some(next),
                    change: RungChange::Rehome,
                });
                None
            }
        }
    }
}

/// Move the relay of `endpoint` from `rung` to `next`, with the endpoint up. The new relay joins
/// the map first and the old one leaves it after: the connection to the old relay stays until the
/// home moves, so a dial by either rung finds the endpoint all the time.
async fn move_relay_in_place(endpoint: &Endpoint, rung: &RelayUrl, next: &RelayUrl) {
    // The relay actor of iroh shares the config of a relay.
    let config = Arc::new(rung_config(next));
    endpoint.insert_relay(next.clone(), config).await;
    endpoint.remove_relay(rung).await;
}

/// One probe round of the rungs below the home, in a task of its own beside the liveness reads.
#[derive(Debug)]
struct ReturnRound {
    stop: watch::Sender<()>,
    /// The rungs that answered, and the time at which the round ended.
    task: n0future_task::JoinHandle<(Vec<RelayUrl>, Instant)>,
}

impl ReturnRound {
    /// Start a round that probes each of `below`.
    fn spawn(below: Vec<RelayUrl>, probe: Duration) -> Self {
        let (stop, stopped) = watch::channel(());
        let task = n0future_task::spawn(async move {
            let answered = probe_lower_rungs(&below, probe, &stopped).await;
            (answered, Instant::now())
        });
        Self { stop, task }
    }
}

/// The rungs that answered the round in flight, and the time at which it ended, once it ends. A
/// round that panicked answers none, at the time that it is read. Never resolves without a round.
async fn round_answers(round: &mut Option<ReturnRound>) -> (Vec<RelayUrl>, Instant) {
    let Some(running) = round.as_mut() else {
        return future::pending().await;
    };
    let ended = (&mut running.task)
        .await
        .unwrap_or_else(|_| (Vec::new(), Instant::now()));
    *round = None;
    ended
}

/// Stop the round in flight, and wait until its probes have closed their endpoints.
async fn cancel_round(round: &mut Option<ReturnRound>) {
    if let Some(ReturnRound { stop, task }) = round.take() {
        drop(stop);
        drop(task.await);
    }
}

/// The wait before the next return round. A round that found a lower rung keeps the rounds at
/// `return_every`, so the hold is counted. A round that found none doubles the wait, up to
/// `return_backoff_max`: a member on a later rung while the lower rungs stay down probes them ever
/// more sparsely. The first wait is the return interval of 1 minute, above the 30 s floor of the
/// relay-less backoff, so the floor plays no part here.
fn next_return_wait(current: Duration, found: bool, times: HomingTimes) -> Duration {
    if found {
        times.return_every
    } else {
        current.saturating_mul(2).min(times.return_backoff_max)
    }
}

/// Resolves once `endpoint` closes, or once `stop`'s sender is dropped.
async fn ended(endpoint: &Endpoint, stop: Option<&watch::Receiver<()>>) {
    tokio::select! {
        _closed = endpoint.closed() => {}
        () = stopped(stop.cloned()) => {}
    }
}

/// Whether `endpoint` closed, or `stop`'s sender is gone.
fn is_ended(endpoint: &Endpoint, stop: Option<&watch::Receiver<()>>) -> bool {
    endpoint.is_closed() || stop.is_some_and(is_stopped)
}

/// Run `walk` with a stop that fires when `endpoint` closes or `stop`'s sender is dropped, and
/// return what it selects. On an end the walk still ends, and closes its probe endpoints, before
/// this returns.
async fn walk_until_ended<Walk, Fut>(
    endpoint: &Endpoint,
    stop: Option<&watch::Receiver<()>>,
    walk: Walk,
) -> Option<RelayUrl>
where
    Walk: FnOnce(watch::Receiver<()>) -> Fut,
    Fut: Future<Output = Option<RelayUrl>>,
{
    let (stop_walk, stopped_walk) = watch::channel(());
    let walking = walk(stopped_walk);
    tokio::pin!(walking);
    tokio::select! {
        selected = &mut walking => selected,
        () = ended(endpoint, stop) => {
            drop(stop_walk);
            walking.await;
            None
        }
    }
}

/// Time a relay connection to each rung of `list` at once, in the order of the list. With
/// [`Window::Short`] it waits [`RELAY_SPEED_GRACE`] after the first answer and no longer: a later
/// rung is not the fastest. With [`Window::Full`] it waits for each rung up to `probe`. It
/// ends early once `stop`'s sender is dropped. Every probe closes its endpoint before this returns.
async fn rung_speeds(
    list: &[RelayUrl],
    probe: Duration,
    window: Window,
    stop: &watch::Receiver<()>,
) -> Vec<RungSpeed<RelayUrl>> {
    use futures_util::StreamExt as _;

    let (stop_probes, probes_stopped) = watch::channel(());
    let mut stop_probes = Some(stop_probes);
    let mut probes: FuturesUnordered<_> = list
        .iter()
        .enumerate()
        .map(|(index, rung)| {
            let probes_stopped = probes_stopped.clone();
            async move {
                let started = Instant::now();
                let at_refusal = window == Window::Accepts;
                let reachable =
                    relay_rung_reachable_at(rung, probe, at_refusal, Some(probes_stopped)).await;
                (index, reachable.map(|at| at.duration_since(started)))
            }
        })
        .collect();
    let mut speeds: Vec<RungSpeed<RelayUrl>> = list
        .iter()
        .map(|rung| RungSpeed {
            rung: rung.clone(),
            tunnel: is_tunnel(rung),
            took: None,
        })
        .collect();
    let mut grace: Option<Instant> = None;
    loop {
        let grace_ends = async {
            match grace {
                Some(until) => {
                    n0future_time::sleep(until.saturating_duration_since(Instant::now())).await;
                }
                None => future::pending().await,
            }
        };
        tokio::select! {
            answer = probes.next() => {
                let Some((index, took)) = answer else {
                    return speeds;
                };
                if let Some(speed) = speeds.get_mut(index) {
                    speed.took = took;
                }
                if window == Window::Short && took.is_some() && grace.is_none() {
                    grace = Some(Instant::now() + RELAY_SPEED_GRACE);
                }
            }
            () = grace_ends, if stop_probes.is_some() => stop_probes = None,
            () = stopped(Some(stop.clone())), if stop_probes.is_some() => stop_probes = None,
        }
    }
}

/// Whether `url` is a tunnel rung of the default list.
fn is_tunnel(url: &RelayUrl) -> bool {
    DEFAULT_RELAY_LIST_URLS
        .iter()
        .zip(DEFAULT_RELAY_LIST)
        .any(|(rung, default)| rung == url && default.path == RelayPath::Tunnel)
}

/// Probe each of `rungs` at once, and return the rungs that answered, in their order. Each rung
/// that answers counts, not only the lowest one, so that a rung that flaps does not hold back a
/// steady rung above it ([`return_watch::ReturnWatch`]). Once `stop`'s sender is dropped, every probe ends and
/// closes its endpoint before this returns.
async fn probe_lower_rungs(
    rungs: &[RelayUrl],
    probe: Duration,
    stop: &watch::Receiver<()>,
) -> Vec<RelayUrl> {
    let probes = rungs
        .iter()
        .map(|rung| relay_rung_reachable(rung, probe, Some(stop.clone())));
    let answers: Vec<bool> = future_util::join_all(probes).await;
    let mut answered = Vec::new();
    let paired = rungs.iter().zip(answers);
    for (rung, answer) in paired {
        if answer {
            answered.push(rung.clone());
        }
    }
    answered
}

/// The rungs of `list` below `home`. Empty when `home` is rung 0, or is not on the list.
fn rungs_below<'list, Rung: PartialEq>(list: &'list [Rung], home: &Rung) -> &'list [Rung] {
    let position = list.iter().position(|rung| rung == home).unwrap_or(0);
    list.get(..position).unwrap_or_default()
}

/// The rungs that a walk probes: the whole list, or without `rung` when it never connected.
fn rungs_to_walk<Rung: Clone + PartialEq>(
    list: &[Rung],
    rung: &Rung,
    skip_rung: bool,
) -> Vec<Rung> {
    list.iter()
        .filter(|other| !skip_rung || *other != rung)
        .cloned()
        .collect()
}

/// Whether the last net report of the endpoint has a preferred relay, or none has run yet.
#[cfg(not(target_arch = "wasm32"))]
fn probes_answer(endpoint: &Endpoint) -> bool {
    endpoint
        .net_report()
        .get()
        .is_none_or(|report| report.preferred_relay.is_some())
}

/// A browser has no net report: the status of the home relay decides alone. A relay that dies keeps
/// its connection in the status for minutes, so a browser peer stays on a dead rung for that long.
#[cfg(target_arch = "wasm32")]
fn probes_answer(_endpoint: &Endpoint) -> bool {
    true
}

/// Whether the endpoint holds a live relay connection to `rung`.
fn home_connected(statuses: &[RelayStatus], rung: &RelayUrl) -> bool {
    statuses
        .iter()
        .any(|status| status.url() == rung && status.is_connected())
}

/// Whether the endpoint holds a live connection to its home relay, whichever it is.
pub(crate) fn relay_is_connected(endpoint: &Endpoint) -> bool {
    let statuses = endpoint.home_relay_status().get();
    statuses.iter().any(RelayStatus::is_connected)
}

/// Wait until the endpoint holds a live connection to its home relay, whichever it is, or closes.
pub(crate) async fn relay_connects(endpoint: &Endpoint) {
    let mut status = endpoint.home_relay_status();
    while !status.get().iter().any(RelayStatus::is_connected) {
        if status.updated().await.is_err() {
            return;
        }
    }
}

/// Wait until the endpoint holds a live relay connection to `rung`. `false` once the watcher ends.
async fn wait_for_home_connection(
    status: &mut impl Watcher<Value = Vec<RelayStatus>>,
    rung: &RelayUrl,
) -> bool {
    loop {
        if home_connected(&status.get(), rung) {
            return true;
        }
        if status.updated().await.is_err() {
            return false;
        }
    }
}

/// Walk a relay list and return the first **reachable** rung
/// — the deterministic bootstrap relay every member converges on under
/// equal visibility. Reachability is "an endpoint pinned to this single
/// relay reaches `online()` within `per_rung`": iroh pings the relay and
/// only reports online once a home relay is chosen, so a successful
/// `online()` against a one-relay `RelayMode` *is* that rung being live.
///
/// The walk starts the probe of each rung [`RELAY_RUNG_STAGGER`] after the one
/// below it, or at once when the rung below says no. A healthy rung 0 answers
/// before rung 1 starts, so the later rungs see no probe. A list of silent
/// rungs costs one window of `per_rung` plus the staggers, not one window for
/// each rung. Eight concurrent probes cost about the CPU of eight probes in
/// order, and about 80 sockets at the peak.
///
/// `None` ⇒ the list is empty (relay disabled) or every rung was
/// unreachable; the caller then leans on mDNS/DHT (the other reliability
/// layers). Also `None` once `stop`'s sender is dropped: the walk ends
/// early, but every probe endpoint is still closed before this returns.
pub(crate) async fn select_bootstrap_rung(
    list: &[RelayUrl],
    per_rung: Duration,
    stop: Option<&watch::Receiver<()>>,
) -> Option<RelayUrl> {
    let probe = |rung: RelayUrl, probes_stopped| async move {
        let reachable = relay_rung_reachable(&rung, per_rung, Some(probes_stopped)).await;
        if !reachable {
            tracing::debug!(target: "habilis_network::lookup", relay = %rung, "bootstrap relay rung did not answer");
        }
        reachable
    };
    let selected = select_first_reachable(list, stop, RELAY_RUNG_STAGGER, probe).await;
    match &selected {
        Some(rung) => {
            tracing::info!(target: "habilis_network::lookup", relay = %rung, "selected bootstrap relay rung");
        }
        None if !list.is_empty() => {
            tracing::info!(target: "habilis_network::lookup", rungs = list.len(), "no relay list rung reachable; relying on mDNS/DHT");
        }
        None => {}
    }
    selected
}

/// The pure list walk behind [`select_bootstrap_rung`]: start the probe of
/// rung 0 at once, and of each later rung `stagger` after the one before it,
/// or at once when a rung says no. Return the lowest rung for which
/// `reachable` is `true`, else `None`. A rung wins only when every rung
/// below it said no, so a lower rung that answers late still beats a higher
/// rung that answers early. That is what makes the selection deterministic
/// across members, and what makes a recovered earlier rung win over a later
/// one on every (re)selection.
///
/// A rung that answered while a lower rung was still silent has waited for it, and can be offline
/// by the time that the lower rung says no. The walk asks that rung again before it takes it, and
/// falls through to the next rung if it says no. A rung whose own answer arrives after every rung
/// below it said no is taken at once: rung 0 is one probe.
///
/// Each probe gets a receiver whose sender the walk drops once it decides, or
/// once `stop`'s sender is dropped. The walk then starts no more probes and
/// waits for every probe to end, so no probe outlives it. Generic over the
/// reachability probe so the order logic is unit tested without touching the
/// network.
async fn select_first_reachable<Probe, Fut>(
    list: &[RelayUrl],
    stop: Option<&watch::Receiver<()>>,
    stagger: Duration,
    mut reachable: Probe,
) -> Option<RelayUrl>
where
    Probe: FnMut(RelayUrl, watch::Receiver<()>) -> Fut,
    Fut: Future<Output = bool>,
{
    use futures_util::StreamExt as _;

    let (stop_probes, probes_stopped) = watch::channel(());
    let mut stop_probes = Some(stop_probes);
    let mut probes = FuturesUnordered::new();
    let mut unstarted = list.iter().enumerate();
    let mut next_start = Instant::now();
    let mut answers: Vec<Option<bool>> = vec![None; list.len()];
    let mut selected = None;
    loop {
        // The caller can have stopped the walk before it began, or between 2 passes: no probe
        // starts then, as the select below would pick the start before it read the stop.
        if stop.is_some_and(|caller| caller.has_changed().is_err()) {
            stop_probes = None;
        }
        let may_start = stop_probes.is_some() && unstarted.len() > 0;
        if may_start && (probes.is_empty() || Instant::now() >= next_start) {
            if let Some((index, rung)) = unstarted.next() {
                let probe = reachable(rung.clone(), probes_stopped.clone());
                probes.push(answer_of(index, probe));
            }
            next_start = Instant::now() + stagger;
            continue;
        }
        if probes.is_empty() {
            return selected;
        }
        let until_next_start = next_start.saturating_duration_since(Instant::now());
        let next = tokio::select! {
            next = probes.next() => next,
            () = n0future_time::sleep(until_next_start), if may_start => continue,
            () = stopped(stop.cloned()), if stop_probes.is_some() => {
                stop_probes = None;
                continue;
            }
        };
        let Some((index, answer)) = next else {
            continue;
        };
        if let Some(slot) = answers.get_mut(index) {
            *slot = Some(answer);
        }
        if !answer {
            next_start = Instant::now();
        }
        if stop_probes.is_none() {
            continue;
        }
        match lowest_reachable(&answers) {
            WalkVerdict::Waiting => {}
            // The rung answered itself, with every rung below it already said no: its answer is
            // fresh.
            WalkVerdict::Rung(lowest) if lowest == index => {
                selected = list.get(lowest).cloned();
                stop_probes = None;
            }
            // A rung below said no after this one answered, and the answer waited behind it. The
            // rung can be offline now, as the old walk, which probed one rung after the other,
            // would have found: ask it again, and take the rung above if it says no.
            WalkVerdict::Rung(lowest) => {
                if let Some(rung) = list.get(lowest)
                    && let Some(slot) = answers.get_mut(lowest)
                {
                    *slot = None;
                    let probe = reachable(rung.clone(), probes_stopped.clone());
                    probes.push(answer_of(lowest, probe));
                }
            }
            WalkVerdict::NoRung => stop_probes = None,
        }
    }
}

/// The answer of one probe, with the index of the rung that it probed.
async fn answer_of(index: usize, probe: impl Future<Output = bool>) -> (usize, bool) {
    (index, probe.await)
}

/// What the answers of a walk so far decide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkVerdict {
    /// A rung below the first answer has not answered yet.
    Waiting,
    /// The lowest rung that answered, now that every rung below it said no.
    Rung(usize),
    /// Every rung said no.
    NoRung,
}

/// What the answers of a walk so far decide, rung by rung from the first.
fn lowest_reachable(answers: &[Option<bool>]) -> WalkVerdict {
    let Some(first_open) = answers.iter().position(|answer| *answer != Some(false)) else {
        return WalkVerdict::NoRung;
    };
    if answers.get(first_open) == Some(&Some(true)) {
        WalkVerdict::Rung(first_open)
    } else {
        WalkVerdict::Waiting
    }
}

/// Probe every rung of `list` for reachability, in order, returning each
/// rung's online status. Unlike `select_bootstrap_rung` this does **not**
/// short-circuit at the first reachable rung — `doctor --mesh` shows the full
/// list's health, not just the bootstrap pick.
///
/// # Examples
///
/// It probes each relay of a list and reports which ones answer. The doc test compiles it but does not run it.
///
/// ```no_run
/// use std::time::Duration;
///
/// use habilis_network::iroh::RelayUrl;
/// use habilis_network::net::probe_relay_list;
///
/// # async fn demo(list: &[RelayUrl]) -> usize {
/// probe_relay_list(list, Duration::from_secs(1)).await.count()
/// # }
/// ```
pub async fn probe_relay_list(
    list: &[RelayUrl],
    per_rung: Duration,
) -> impl Iterator<Item = (RelayUrl, bool)> {
    let mut statuses = Vec::with_capacity(list.len());
    for rung in list {
        let reachable = relay_rung_reachable(rung, per_rung, None).await;
        statuses.push((rung.clone(), reachable));
    }
    statuses.into_iter()
}

/// The relay mode of a probe endpoint: this one rung, without QUIC address discovery. The probe
/// asks whether the relay answers. When the QUIC port of the relay is out of reach (behind a
/// proxy, or blocked), the first net report waits for the 3 s probe timeout of iroh, and
/// `online()` with it: 4 s for each probe, against 0.4 s without the discovery.
fn probe_relay_mode(rung: &RelayUrl) -> RelayMode {
    let mut config = rung_config(rung);
    config.quic = None;
    RelayMode::Custom([config].into_iter().collect())
}

/// The net report of a probe endpoint: without the captive portal check. That check is 1 more request
/// to the relay, and no caller of the probe reads its result. It has a time limit of its own, below the
/// one of the probe, and a relay that is silent for that long would put a warning of iroh in the log.
fn probe_net_report() -> NetReportConfig {
    let mut config = NetReportConfig::default();
    config.captive_portal_check = false;
    config
}

/// Probe a single relay rung: bind an ephemeral endpoint pinned to just
/// this relay and wait for `online()` within `timeout`, or until `stop`'s
/// sender is dropped. Closes the probe endpoint before returning either way.
async fn relay_rung_reachable(
    rung: &RelayUrl,
    timeout: Duration,
    stop: Option<watch::Receiver<()>>,
) -> bool {
    relay_rung_reachable_at(rung, timeout, false, stop)
        .await
        .is_some()
}

/// [`relay_rung_reachable`] with the time at which the probe came online, before its endpoint
/// closed. `None` when the rung is not reachable, and with `ends_at_refusal` as soon as one
/// connection attempt failed.
async fn relay_rung_reachable_at(
    rung: &RelayUrl,
    timeout: Duration,
    ends_at_refusal: bool,
    stop: Option<watch::Receiver<()>>,
) -> Option<Instant> {
    if stop.as_ref().is_some_and(is_stopped) {
        return None;
    }
    let Ok(endpoint) = Endpoint::builder(presets::Minimal)
        .relay_mode(probe_relay_mode(rung))
        .net_report_config(probe_net_report())
        .bind()
        .await
    else {
        return None;
    };
    let reachable = tokio::select! {
        online = n0future_time::timeout(timeout, endpoint.online()) => {
            online.ok().map(|()| Instant::now())
        }
        () = connection_failed(&endpoint), if ends_at_refusal => None,
        () = stopped(stop) => None,
    };
    endpoint.close().await;
    reachable
}

/// Resolves once a connection of `endpoint` to its home relay failed.
async fn connection_failed(endpoint: &Endpoint) {
    let mut status = endpoint.home_relay_status();
    while !any_failed(&status.get()) {
        if status.updated().await.is_err() {
            return future::pending().await;
        }
    }
}

/// Whether a connection to one of the relays of `statuses` failed.
fn any_failed(statuses: &[RelayStatus]) -> bool {
    statuses.iter().any(|relay| relay.last_error().is_some())
}

/// Resolves once `stop`'s sender is dropped; never without a `stop`.
async fn stopped(stop: Option<watch::Receiver<()>>) {
    match stop {
        Some(mut stop) => while stop.changed().await.is_ok() {},
        None => future::pending().await,
    }
}

/// Whether `stop`'s sender is gone.
fn is_stopped(stop: &watch::Receiver<()>) -> bool {
    stop.has_changed().is_err()
}

/// Compare the freshly-selected rung against the one we are homed on.
/// Pure (no IO, no beacon/relay-enabled gating — that is the caller's
/// concern) so the change-detection policy is unit-tested directly:
/// `Rehome` iff the rung differs (the current one died, an earlier
/// preferred one recovered, or every rung is now down → `Rehome(None)`).
#[must_use]
pub(crate) fn plan_rung_refresh(
    current: Option<&RelayUrl>,
    selected: Option<RelayUrl>,
) -> RungRefresh {
    if selected.as_ref() == current {
        RungRefresh::NoChange
    } else {
        RungRefresh::Rehome(selected)
    }
}

/// Debounce for the beacon's rung-liveness self-monitor: should
/// `consecutive_fails` failed `online()` polls count as the rung being
/// gone? `>=` [`RELAY_LIVENESS_FAILS_TO_EVICT`] so a single transient
/// blip (iroh auto-reconnects its home relay within a tick) is ignored
/// and only a sustained outage triggers a re-walk. Pure, so the
/// threshold behaviour is unit-tested without the network.
fn should_evict_rung(consecutive_fails: u32) -> bool {
    consecutive_fails >= RELAY_LIVENESS_FAILS_TO_EVICT
}

/// The next inter-round backoff for the relay-less rediscovery loop:
/// double `current`, saturating at [`RELAY_REPROBE_BACKOFF_MAX`].
/// The first wait is [`RELAY_REPROBE_BACKOFF_MIN`] (the caller
/// seeds `current` with it); thereafter the beacon keeps re-walking the
/// list forever, just ever more sparsely while every rung stays down.
/// Pure, so the progression is unit-tested.
fn next_relay_backoff(current: Duration) -> Duration {
    let max = RELAY_REPROBE_BACKOFF_MAX;
    current.saturating_mul(2).min(max)
}

/// Spawn the relay-rung liveness/discovery monitor — one per co-hosted
/// beacon, run as its **own** task so relay probes never stall the
/// gossip co-host or the event loop. It **never stops probing**:
///
/// - **Homed** (`home`, the rung the event loop homed the beacon on):
///   follow the list by the liveness signal of its relay
///   ([`follow_rung`]). On a sustained outage, re-walk the list once and
///   publish the rung it picks; the event loop re-homes the beacon on it.
///   A walk that picks the same rung, or finds no rung, publishes nothing,
///   and the beacon goes on following on its rung. On a later rung, move the relay of the beacon
///   in place to the lowest rung below it once it answered every round for [`RELAY_RETURN_HOLD`](tuning::RELAY_RETURN_HOLD),
///   and tell the event loop ([`RungChange::Moved`]). The beacon is not shed and not claimed again,
///   and the monitor goes on following. The rendezvous address names every rung, and the
///   connection to the old relay stays until the home moves, so a joiner reaches the beacon all
///   the time.
/// - **Relay-less** (no rung): re-walk the list; a reachable rung ⇒
///   publish it; an empty round ⇒ back off ([`next_relay_backoff`]) and
///   loop.
///
/// A publish after a failed rung ([`RungChange::Rehome`]) flows to the event loop's rung-update
/// arm, which re-homes the beacon (drop + rebuild) — spawning a fresh monitor for the new state. So
/// the monitor returns after that publish, or once `beacon::Rendezvous` stops it, publishing
/// nothing. It returns after a move in place only when the beacon stops it.
#[must_use]
pub(crate) fn spawn_relay_monitor(
    endpoint: Endpoint,
    list: Vec<RelayUrl>,
    rung_tx: mpsc::UnboundedSender<RungDecision>,
    home: Option<RelayUrl>,
    generation: Generation,
) -> StoppableTask {
    StoppableTask::spawn(|stop| async move {
        let mover = Mover {
            rung_tx: &rung_tx,
            generation,
        };
        match home {
            Some(home) => {
                follow_rung(
                    &endpoint,
                    &list,
                    home,
                    HomingTimes::live(),
                    mover,
                    Some(&stop),
                )
                .await;
            }
            None => {
                monitor_relay_less(&list, &rung_tx, generation, RELAY_RUNG_PROBE, &stop).await;
            }
        }
    })
}

/// Relay-less: keep re-walking the list to rediscover a rung, backing off
/// after each fruitless round so an all-down list isn't hammered. Never
/// stops. Split out of [`spawn_relay_monitor`] so the loop body is not
/// nested in its spawned future.
async fn monitor_relay_less(
    list: &[RelayUrl],
    rung_tx: &mpsc::UnboundedSender<RungDecision>,
    generation: Generation,
    probe: Duration,
    stop: &watch::Receiver<()>,
) {
    let mut backoff = RELAY_REPROBE_BACKOFF_MIN;
    loop {
        let selected = select_bootstrap_rung(list, probe, Some(stop)).await;
        if is_stopped(stop) {
            return;
        }
        if let Some(rung) = selected {
            tracing::info!(
                target: "habilis_network::lookup",
                relay = %rung,
                "relay-less beacon rediscovered a reachable rung"
            );
            let _ = rung_tx.send(RungDecision {
                from: Some(generation),
                rung: Some(rung),
                change: RungChange::Rehome,
            });
            return;
        }
        tokio::select! {
            () = n0future_time::sleep(backoff) => {}
            () = stopped(Some(stop.clone())) => return,
        }
        backoff = next_relay_backoff(backoff);
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_RELAY_LIST_URLS, RELAY_LIVENESS_FAILS_TO_EVICT, RelayChoice, RelayUrl, RungChange,
        RungDecision, RungRefresh, next_relay_backoff, plan_rung_refresh, relay_list,
        select_bootstrap_rung, select_first_reachable, should_evict_rung,
    };
    use crate::beacon::DoorPlan;
    use crate::lookup::{TransportOpts, build_peer_endpoint, build_peer_webrtc};
    use crate::protocol::meshes::LookupOpts;
    use crate::transport::BeaconBegun;
    use iroh::defaults::DEFAULT_RELAY_QUIC_PORT;
    use iroh::{RelayMode, Watcher as _};
    use iroh_relay::server::Server;
    use n0_future::task as n0future_task;
    use std::net::{Ipv4Addr, TcpListener};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::{TcpListener as AsyncListener, TcpStream};
    use tokio::sync::{mpsc, watch};
    use tokio::task::JoinHandle;

    use crate::beacon::{Rendezvous, RendezvousParams};
    use crate::lookup::{HomePolicy, test_relay};
    use crate::transport::PayloadPath;
    use crate::util::tuning;
    use crate::{daemon, testing};
    use iroh::endpoint::{Builder, presets};
    use iroh_gossip::proto::TopicId;
    use std::time::Duration as std_Duration;
    use std::{cell, future};
    use tokio::time;
    /// The default list names only relays of the project.
    #[test]
    fn the_default_list_has_only_our_own_relays() {
        let _guard = ::habilis_network_test_tracing::init();
        for url in DEFAULT_RELAY_LIST_URLS.iter() {
            let host = url.host_str().expect("a list relay URL has a host");
            assert!(
                host.ends_with(".agent-habilis.com"),
                "{host} is not a relay of the project"
            );
        }
    }

    /// The beacon of every mesh on the default list takes the first rung that
    /// answers, so rung 0 carries the bootstrap load. It is a direct rung, so a
    /// member homed on it learns its public address.
    #[test]
    fn rung_zero_is_a_direct_rung_with_qad() {
        let _guard = ::habilis_network_test_tracing::init();
        let rung_zero = &DEFAULT_RELAY_LIST_URLS[0];
        assert_eq!(
            rung_zero.as_str(),
            "https://nyc-relay1.agent-habilis.com/",
            "rung 0 of the default list"
        );
        assert_eq!(
            qad_port(rung_zero),
            Some(DEFAULT_RELAY_QUIC_PORT),
            "rung 0 asks for QUIC address discovery on the default port"
        );
    }

    /// The QUIC address discovery port of the relay config of a rung, if any.
    fn qad_port(url: &RelayUrl) -> Option<u16> {
        super::rung_config(url).quic.map(|quic| quic.port)
    }

    /// **The default list, in order, with the QUIC address discovery of each rung.**
    ///
    /// A direct rung answers QUIC address discovery. A tunnel rung carries no UDP, so an endpoint
    /// that asks it for the discovery waits 3 s for its first net report and has no home relay
    /// until then.
    #[test]
    fn the_default_list_is_typed_rung_by_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        let direct = Some(DEFAULT_RELAY_QUIC_PORT);
        let expected = [
            ("https://nyc-relay1.agent-habilis.com/", direct),
            ("https://ams-relay1.agent-habilis.com/", direct),
            ("https://sfo-relay1.agent-habilis.com/", direct),
        ];
        let actual: Vec<(&str, Option<u16>)> = DEFAULT_RELAY_LIST_URLS
            .iter()
            .map(|url| (url.as_str(), qad_port(url)))
            .collect();
        assert_eq!(
            actual, expected,
            "each default rung, in order, with its QUIC address discovery port. All nodes of a mesh \
             must have the same list: a change of it needs a change file with `default: major`"
        );
    }

    /// The QUIC address discovery port of a beacon homed on `raw`: its one-rung custom list.
    fn beacon_qad(raw: &str) -> Option<u16> {
        let rung: RelayUrl = raw.parse().expect("a literal https URL parses");
        let relay_map = super::one_rung_mode(Some(&rung)).relay_map();
        let config = relay_map.get(&rung).expect("the rung is in the relay map");
        config.quic.as_ref().map(|quic| quic.port)
    }

    /// **A beacon on a default rung asks for the QUIC address discovery of that rung.**
    ///
    /// The beacon homes on its rung through a one-rung custom list
    /// (`beacon::beacon_lookups`), so the setting follows the URL of the rung, not the choice that
    /// names it.
    #[test]
    fn a_beacon_on_a_default_rung_gets_the_qad_of_that_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            beacon_qad("https://nyc-relay1.agent-habilis.com/"),
            Some(DEFAULT_RELAY_QUIC_PORT),
            "a beacon on a direct rung asks for QUIC address discovery"
        );
    }

    /// **A custom rung that the default list does not name keeps the rule of its scheme.**
    ///
    /// A custom list is URLs only, on the wire and in the API. An https rung asks for QUIC
    /// address discovery on the default port. An http rung has no TLS, and QUIC needs TLS, so it
    /// asks for none.
    #[test]
    fn a_custom_rung_takes_the_qad_of_its_scheme() {
        let _guard = ::habilis_network_test_tracing::init();
        let https: RelayUrl = "https://custom.example/"
            .parse()
            .expect("a literal https URL parses");
        let http: RelayUrl = "http://custom.example/"
            .parse()
            .expect("a literal http URL parses");
        assert_eq!(
            qad_port(&https),
            Some(DEFAULT_RELAY_QUIC_PORT),
            "a custom https rung asks for QUIC address discovery on the default port"
        );
        assert_eq!(
            qad_port(&http),
            None,
            "a custom http rung asks for no QUIC address discovery"
        );
    }

    /// **A new default list changes no mesh id.**
    ///
    /// The default choice puts one flag byte in the mesh config and no relay URL. An old build and
    /// a new build with a different default list derive the same mesh id and the same topic. A
    /// custom list is the case that puts URLs on the wire.
    #[test]
    fn the_default_list_is_not_on_the_wire() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pinned = Vec::new();
        LookupOpts::new(RelayChoice::Pinned).encode_into(&mut pinned);
        assert_eq!(
            pinned,
            [0b0100],
            "the default choice is one flag byte: relay on, no custom list"
        );
        let url: RelayUrl = "https://a.example/"
            .parse()
            .expect("a literal https URL parses");
        let mut custom = Vec::new();
        LookupOpts::new(RelayChoice::Custom(vec![url])).encode_into(&mut custom);
        assert!(
            custom.len() > pinned.len(),
            "a custom list puts its URLs on the wire"
        );
    }

    /// Safari refuses the TLS certificate of a host written with a trailing
    /// dot, so a browser member could reach no dotted rung at all.
    #[test]
    fn no_list_rung_has_a_trailing_dot() {
        let _guard = ::habilis_network_test_tracing::init();
        let hosts = DEFAULT_RELAY_LIST_URLS
            .iter()
            .filter_map(|url| url.host_str());
        let dotted: Vec<&str> = hosts.filter(|host| host.ends_with('.')).collect();
        assert!(dotted.is_empty(), "dotted list hosts: {dotted:?}");
    }

    #[test]
    fn pinned_list_resolves_to_prod_set() {
        let _guard = ::habilis_network_test_tracing::init();
        let pinned: Vec<_> = relay_list(&RelayChoice::Pinned).collect();
        assert_eq!(
            pinned, *DEFAULT_RELAY_LIST_URLS,
            "Pinned ⇒ the full default list"
        );
        assert!(
            relay_list(&RelayChoice::Disabled).next().is_none(),
            "a disabled choice has an empty list"
        );
        let url: RelayUrl = "https://a.example./"
            .parse()
            .expect("a literal https URL parses");
        let custom = vec![url];
        let list: Vec<_> = relay_list(&RelayChoice::Custom(custom.clone())).collect();
        assert_eq!(list, custom, "a pinned list resolves to the given rungs");
    }

    // --- the home rung of a peer endpoint -----------------------------
    //
    // iroh picks its home relay by latency and stays on a full one, so the map of a peer endpoint
    // holds 1 rung and the engine picks it: the fastest rung that accepts a connection.

    /// **A peer binds with no relay, and chooses from the whole list.**
    ///
    /// iroh homes on the relay with the lowest latency, so a map with 2 rungs could home on the
    /// full one. A map with a first rung would name it before the engine chose.
    #[test]
    fn a_peer_binds_with_no_relay_and_chooses_from_the_whole_list() {
        let _guard = ::habilis_network_test_tracing::init();
        let list = rungs(&["first", "second", "third"]);
        let (mode, homing) = super::peer_relay_mode(&RelayChoice::Custom(list.clone()));
        let held: Vec<RelayUrl> = mode.relay_map().urls();
        assert!(held.is_empty(), "the relay map is empty: {held:?}");
        let homing = homing.expect("a list of 3 rungs has a choice to make");
        assert_eq!(
            homing.list, list,
            "the endpoint chooses from the whole list"
        );
    }

    /// A default peer binds with no relay, and chooses from the whole default list.
    #[test]
    fn a_default_peer_binds_with_no_relay_and_chooses_from_the_default_list() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mode, homing) = super::peer_relay_mode(&RelayChoice::Pinned);
        let held: Vec<RelayUrl> = mode.relay_map().urls();
        assert!(held.is_empty(), "the relay map is empty: {held:?}");
        let homing = homing.expect("the default list has a choice to make");
        assert_eq!(
            homing.list, *DEFAULT_RELAY_LIST_URLS,
            "the endpoint chooses from the whole default list"
        );
    }

    #[test]
    fn the_rungs_below_a_home() {
        let _guard = ::habilis_network_test_tracing::init();
        let list = rungs(&["a", "b", "c"]);
        assert_eq!(
            super::rungs_below(&list, &rung("c")),
            &list[..2],
            "the rungs below rung 2 are rungs 0 and 1"
        );
        assert!(
            super::rungs_below(&list, &rung("a")).is_empty(),
            "rung 0 has no rung below it"
        );
        assert!(
            super::rungs_below(&list, &rung("elsewhere")).is_empty(),
            "a home that is not on the list has no rung below it"
        );
    }

    /// **A probe endpoint does not wait for QUIC address discovery.**
    ///
    /// The probe asks one question: does this relay answer? An endpoint with QUIC address discovery
    /// on holds its first net report until the 3 s probe timeout of iroh when the QUIC port of the
    /// relay is out of reach (behind a proxy, or blocked), so `online()` took 4 s on every rung,
    /// every time an endpoint was built. The probe needs the relay connection, not the discovery.
    #[test]
    fn a_probe_endpoint_does_not_wait_for_quic_address_discovery() {
        let _guard = ::habilis_network_test_tracing::init();
        let rung = rung("probe.example");
        let relay_map = super::probe_relay_mode(&rung).relay_map();
        let config = relay_map.get(&rung).expect("the rung is in the relay map");
        assert!(
            config.quic.is_none(),
            "the probe of a rung does not ask for QUIC address discovery"
        );
    }

    /// A dial by an address that names a relay the dialer does not hold in its map. If it
    /// completes, two endpoints on different home relays still reach each other, so a split home
    /// relay does not explain a failed dial.
    #[test]
    fn a_dial_reaches_a_peer_homed_on_a_relay_that_is_not_in_the_map_of_the_dialer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            const ALPN: &[u8] = b"habilis-network/test-dial";
            let (relay_a, _server_a) = test_relay::spawn_plain().await.expect("a local relay");
            let (relay_b, _server_b) = test_relay::spawn_plain().await.expect("a local relay");
            let producer_builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::custom([relay_a.clone()]))
                .alpns(vec![ALPN.to_vec()]);
            let producer = producer_builder.bind().await.expect("bind the producer");
            let consumer_builder =
                iroh::Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([relay_b]));
            let consumer = consumer_builder.bind().await.expect("bind the consumer");
            producer.online().await;
            consumer.online().await;
            let accepting = producer.clone();
            let accept = n0future_task::spawn(async move {
                if let Some(incoming) = accepting.accept().await
                    && let Ok(connection) = incoming.await
                {
                    connection.closed().await;
                }
            });

            let address = iroh::EndpointAddr::new(producer.id()).with_relay_url(relay_a);
            let dialed =
                time::timeout(std_Duration::from_secs(15), consumer.connect(address, ALPN)).await;

            consumer.close().await;
            producer.close().await;
            accept.abort();
            assert!(
                matches!(dialed, Ok(Ok(_))),
                "the dial across 2 relays failed: {dialed:?}"
            );
        });
    }

    /// The home relay of an endpoint, once it is online.
    async fn home_of(endpoint: &iroh::Endpoint) -> Vec<RelayUrl> {
        time::timeout(std_Duration::from_secs(15), endpoint.online())
            .await
            .expect("the endpoint is online within 15 s");
        endpoint.addr().relay_urls().cloned().collect()
    }

    /// **A peer endpoint does not wait for the relay probes to bind.**
    ///
    /// The choice of the rung runs after the bind. Before the bind, with every rung of the list
    /// out of reach, the bind would take the sum of the probes (up to 10 s each, one after the
    /// other), and the member would not be ready for that long.
    #[test]
    fn a_peer_endpoint_binds_at_once_when_every_rung_is_out_of_reach() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            let lookups = lookups_on(vec![refused_rung(), refused_rung()]);

            let built =
                time::timeout(std_Duration::from_secs(3), build_peer_endpoint(&lookups)).await;

            let endpoint = built
                .expect("the bind returns within 3 s")
                .expect("a peer endpoint");
            endpoint.close().await;
        });
    }

    /// **A rung that answers a plain request and refuses the relay connection does not hold the
    /// endpoint.**
    ///
    /// The relay in front of a real one forwards until the flag turns on. Then it cuts the open
    /// connections, still forwards a plain request, and refuses the relay upgrade with 403. The
    /// probe of the net report gets a real answer. The net report still drops its preferred relay
    /// in the end: the mutation that ignores the status of the home relay passes this test too,
    /// about 20 s later (51 s against 31 s). So the test pins the behavior, not the signal.
    #[test]
    #[ignore = "60 s: waits for the endpoint to judge the rung dead and walk the list"]
    fn a_peer_endpoint_leaves_a_rung_that_refuses_the_relay_connection() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Failed to connect to relay server",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Lost connection to relay server",
            );
            let (real, _real_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (front, half_open) = spawn_switchable_relay(&real).await;
            let (second, _second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let endpoint = build_peer_endpoint(&lookups_on(vec![front.clone(), second.clone()]))
                .await
                .expect("a peer endpoint");
            assert_eq!(
                home_of(&endpoint).await,
                vec![front],
                "the first home relay"
            );

            half_open.store(true, Ordering::SeqCst);

            let moved = time::timeout(
                std_Duration::from_secs(90),
                home_becomes(&endpoint, &second),
            )
            .await;
            endpoint.close().await;
            assert!(
                moved.is_ok(),
                "the endpoint stayed on a rung that refuses the relay connection"
            );
        });
    }

    /// Short times for a test of the return to a lower rung: a probe of 2 s, a liveness read and
    /// a return probe each second, and a hold of `hold`.
    fn return_times(hold: std_Duration) -> super::HomingTimes {
        super::HomingTimes {
            probe: std_Duration::from_secs(2),
            interval: std_Duration::from_secs(1),
            return_every: std_Duration::from_secs(1),
            return_backoff_max: std_Duration::from_hours(1),
            return_hold: hold,
            settle: std_Duration::from_secs(10),
            remeasure: std_Duration::from_hours(1),
            jitter: super::Jitter::OFF,
        }
    }

    /// Follow from `rung`, which `endpoint` is on, as a peer endpoint that also moves for speed
    /// does.
    fn follow_from(
        endpoint: iroh::Endpoint,
        list: Vec<RelayUrl>,
        rung: RelayUrl,
        times: super::HomingTimes,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            super::follow_peer(&endpoint, &list, rung, HomePolicy::FollowFastest, times).await;
        })
    }

    /// An endpoint that a relay which is full by now has already connected stays on it: the
    /// relay refuses the probe, and holds its member. Endpoints that ask at once share the probe.
    #[test]
    fn a_kept_relay_that_refuses_the_probe_is_kept_by_the_member_that_it_connected() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (behind, _server) = test_relay::spawn_plain().await.expect("a relay");
            let (near, full, refused) = spawn_filling_relay(&behind).await;
            let member = build_peer_endpoint(&lookups_on(vec![near.clone()]))
                .await
                .expect("a member");
            member.online().await;
            let others = [
                build_peer_endpoint(&lookups_on(vec![refused_rung()]))
                    .await
                    .expect("an endpoint"),
                build_peer_endpoint(&lookups_on(vec![refused_rung()]))
                    .await
                    .expect("an endpoint"),
            ];
            full.store(true, Ordering::SeqCst);
            let probe = std_Duration::from_secs(10);
            let (kept, first, second) = tokio::join!(
                super::kept_home_stands(&member, &near, probe),
                super::kept_home_stands(&others[0], &near, probe),
                super::kept_home_stands(&others[1], &near, probe),
            );

            assert_eq!(kept, Some(true), "the connected member stays");
            assert_eq!(
                (first, second),
                (Some(false), Some(false)),
                "the others leave"
            );
            assert_eq!(refused.load(Ordering::SeqCst), 1, "one probe for all");
            member.close().await;
            for other in others {
                other.close().await;
            }
        });
    }

    /// A relay URL in front of `real` that holds each new connection for `delay` before it forwards.
    async fn spawn_slow_relay(real: &RelayUrl, delay: std_Duration) -> RelayUrl {
        use tokio::io::copy_bidirectional;
        let host = real.host_str().expect("the relay URL has a host");
        let upstream = format!("{host}:{}", real.port().expect("the relay URL has a port"));
        let listener: AsyncListener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free loopback port");
        let port = listener.local_addr().expect("the bound address").port();
        tokio::spawn(async move {
            while let Ok((mut stream, _peer)) = listener.accept().await {
                let upstream = upstream.clone();
                tokio::spawn(async move {
                    time::sleep(delay).await;
                    if let Ok(mut onward) = TcpStream::connect(&upstream).await {
                        drop(copy_bidirectional(&mut stream, &mut onward).await);
                    }
                });
            }
        });
        format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses")
    }

    /// **A follower does not walk while the home relay of a move in place is still connecting.**
    ///
    /// The old relay stays the home until the new one connects, and a read of the new rung before
    /// that finds it not connected. Rung 0 takes 1 s to connect, and 2 failed reads of 0.5 s start a
    /// walk, so a follower that counts those reads walks 1 s after the move. The reads of the new
    /// rung count once it is the home. Rung 0 is silent at the start, so the member moves to it
    /// after a later measurement, not before the follower reads.
    #[test]
    fn a_follower_does_not_walk_while_the_relay_of_a_move_in_place_connects() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (real_one, _real_one_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (second, _second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let slow = spawn_slow_relay(&real_one, std_Duration::from_secs(1)).await;
            let (first, silent) = spawn_switchable_relay(&slow).await;
            silent.store(true, Ordering::SeqCst);
            let second = spawn_slow_relay(&second, std_Duration::from_secs(2)).await;
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&second)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            home_of(&endpoint).await;
            let mut times = measure_times(std_Duration::from_secs(3));
            times.interval = std_Duration::from_millis(500);
            times.probe = std_Duration::from_secs(8);
            let before = walks_ended();
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![first.clone(), second.clone()],
                second,
                times,
            );

            time::sleep(std_Duration::from_secs(1)).await;
            silent.store(false, Ordering::SeqCst);
            let returned =
                time::timeout(std_Duration::from_secs(30), home_becomes(&endpoint, &first)).await;
            time::sleep(std_Duration::from_secs(6)).await;
            let walks = walks_ended() - before;
            let home = home_of(&endpoint).await;
            endpoint.close().await;
            drop(follower.await);

            assert!(returned.is_ok(), "the endpoint never moved to rung 0");
            assert_eq!(walks, 0, "the follower walked while rung 0 connected");
            assert_eq!(home, vec![first], "the endpoint left rung 0 again");
        });
    }

    /// **A beacon on a later rung moves to rung 0 in place once rung 0 answers for the hold time.**
    ///
    /// The monitor moves the relay of the beacon, tells the event loop that the beacon moved, and
    /// goes on following. A monitor that acts only on a failure of its own rung never moves while
    /// rung 1 is healthy, so the beacon stays on rung 1 for good.
    #[test]
    fn a_beacon_on_a_later_rung_moves_to_rung_0_in_place_after_the_hold() {
        ::habilis_network_test_tracing::run(
            ::habilis_network_test_tracing::init(),
            move_a_beacon_in_place(None),
        );
    }

    /// **The old relay connection of a beacon that moved in place closes when it is idle.**
    ///
    /// iroh closes the connection to a relay that is not the home after 60 s without traffic
    /// (`RELAY_INACTIVE_CLEANUP_TIME`), so the beacon does not keep a session on the rung that it left.
    #[test]
    #[ignore = "90 s: waits for the inactive timeout of 60 s of the relay actor of iroh"]
    fn the_old_relay_connection_of_a_beacon_that_moved_in_place_closes_when_idle() {
        ::habilis_network_test_tracing::run(
            ::habilis_network_test_tracing::init(),
            move_a_beacon_in_place(Some(std_Duration::from_secs(90))),
        );
    }

    /// Run a beacon on rung 1 until its monitor moves it to rung 0 in place, and check the move.
    /// With `old_closes_within`, also wait for the connection to rung 1 to close.
    async fn move_a_beacon_in_place(old_closes_within: Option<std_Duration>) {
        const ALPN: &[u8] = b"habilis-network/test-moved";
        let (first, _first_server) = test_relay::spawn_plain().await.expect("a local relay");
        let (second, second_server) = test_relay::spawn_plain().await.expect("a local relay");
        let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(super::one_rung_mode(Some(&second)))
            .alpns(vec![ALPN.to_vec()]);
        let endpoint = builder.bind().await.expect("bind the beacon endpoint");
        home_of(&endpoint).await;
        let accepting = endpoint.clone();
        let accept = n0future_task::spawn(async move {
            while let Some(incoming) = accepting.accept().await {
                if let Ok(connection) = incoming.await {
                    n0future_task::spawn(async move {
                        connection.closed().await;
                    });
                }
            }
        });
        let (rung_tx, mut rung_rx): (
            mpsc::UnboundedSender<RungDecision>,
            mpsc::UnboundedReceiver<RungDecision>,
        ) = mpsc::unbounded_channel();
        let mut published: Option<RungDecision> = None;
        let (_stop, stopped) = watch::channel(());
        let hold = std_Duration::from_secs(3);
        let list = [first.clone(), second.clone()];

        let started = time::Instant::now();
        let following = super::follow_rung(
            &endpoint,
            &list,
            second.clone(),
            return_times(hold),
            super::Mover {
                rung_tx: &rung_tx,
                generation: super::Generation::next(),
            },
            Some(&stopped),
        );
        tokio::pin!(following);
        let moved = time::timeout(std_Duration::from_secs(30), async {
            tokio::select! {
                () = &mut following => false,
                decided = rung_rx.recv() => {
                    published = decided;
                    published.is_some()
                }
            }
        })
        .await;
        let took = started.elapsed();
        let decision: RungDecision = published.unwrap_or_default();
        // The old relay stays the home until iroh moves the home: the connection to it is up all
        // the time.
        let home_moved =
            time::timeout(std_Duration::from_secs(30), home_becomes(&endpoint, &first))
                .await
                .is_ok();
        let old_closed = match old_closes_within {
            Some(within) => time::timeout(within, async {
                while second_server.metrics().server.disconnects.get() == 0 {
                    time::sleep(std_Duration::from_millis(100)).await;
                }
            })
            .await
            .is_ok(),
            None => true,
        };
        // Once the old relay connection is gone, a joiner that holds rung 0 only still reaches the
        // beacon by an address that names both rungs.
        let joiner_builder: Builder = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(super::one_rung_mode(Some(&first)));
        let joiner = joiner_builder
            .bind()
            .await
            .expect("bind the joiner endpoint");
        let endpoint_address = iroh::EndpointAddr::new(endpoint.id());
        let address: iroh::EndpointAddr = endpoint_address
            .with_relay_url(first.clone())
            .with_relay_url(second.clone());
        let dialed: bool = if old_closes_within.is_some() {
            time::timeout(std_Duration::from_secs(10), joiner.connect(address, ALPN))
                .await
                .is_ok_and(|connected| connected.is_ok())
        } else {
            true
        };
        let still_following = time::timeout(std_Duration::from_millis(200), &mut following)
            .await
            .is_err();
        accept.abort();
        joiner.close().await;
        endpoint.close().await;

        assert_eq!(
            moved,
            Ok(true),
            "the monitor of a healthy rung 1 moved nothing for 30 s"
        );
        assert_eq!(
            decision.rung,
            Some(first.clone()),
            "the monitor moves to rung 0"
        );
        assert_eq!(
            decision.change,
            RungChange::Moved,
            "the beacon moved in place: the loop must not shed it"
        );
        assert!(
            home_moved,
            "the home relay of the beacon never became rung 0"
        );
        assert!(old_closed, "the beacon kept its connection to rung 1");
        assert!(
            dialed,
            "a joiner did not reach the beacon after the old relay closed"
        );
        assert!(still_following, "the monitor ended after a move in place");
        assert!(
            took >= hold,
            "the monitor moved to rung 0 after {took:?}, before the hold of {hold:?}"
        );
    }

    /// The parameters that the event loop holds for a beacon with the id `id`, homed on `home`.
    fn beacon_params(id: iroh::EndpointId, home: &RelayUrl) -> RendezvousParams {
        RendezvousParams {
            doors: DoorPlan::none(),
            topic_id: TopicId::from_bytes([7u8; 32]),
            id,
            secret: iroh::SecretKey::generate(),
            bind_ports: Vec::new(),
            lookups: LookupOpts::loopback(),
            relay_transport: PayloadPath::DirectOnly,
            bootstrap_relay: Some(home.clone()),
            rung_tx: mpsc::unbounded_channel().0,
            beacon_begun: BeaconBegun::default(),
            bind_options: TransportOpts::default(),
        }
    }

    /// Dial `address` with `joiner` every 100 ms, until 3 s after the loop applied a decision of
    /// the monitor (`decided_at`), or for 60 s. Returns how many dials reached the beacon, and how
    /// many did not in 2 s.
    async fn dial_through_a_return(
        joiner: &iroh::Endpoint,
        address: &iroh::EndpointAddr,
        alpn: &[u8],
        decided_at: &cell::Cell<Option<time::Instant>>,
    ) -> (u32, u32) {
        let (mut reached, mut missed) = (0_u32, 0_u32);
        let started = time::Instant::now();
        loop {
            let after_decision = decided_at
                .get()
                .is_some_and(|at| at.elapsed() >= std_Duration::from_secs(3));
            if after_decision || started.elapsed() >= std_Duration::from_secs(60) {
                return (reached, missed);
            }
            match time::timeout(
                std_Duration::from_secs(2),
                joiner.connect(address.clone(), alpn),
            )
            .await
            {
                Ok(Ok(connection)) => {
                    reached += 1;
                    connection.close(0_u32.into(), b"done");
                }
                _ => missed += 1,
            }
            time::sleep(std_Duration::from_millis(100)).await;
        }
    }

    /// **A return of the beacon to rung 0 leaves it reachable by a joiner that has only the relays.**
    ///
    /// The beacon is on rung 1 while rung 0 is down. Rung 0 comes back, answers for the hold, and
    /// the monitor returns the beacon to it. A joiner with no mDNS, no DHT and no direct address
    /// dials the rendezvous id every 100 ms, by an address that names both rungs, from before the
    /// return to after it. The loop handles the decision of the monitor as the event loop does.
    /// The beacon must stay one endpoint, held by the loop, that every dial reaches, and it must end
    /// homed on rung 0. A beacon that the loop sheds for the return is closed for the time that the
    /// next claim takes, and a joiner in that time reaches nothing.
    #[test]
    fn a_return_of_the_beacon_leaves_it_reachable_for_a_relay_only_joiner() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            const ALPN: &[u8] = b"habilis-network/test-return";
            allow_refused_rung_warnings();
            let (real_one, _real_one_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (real_two, _real_two_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (first, first_refuses) = spawn_switchable_relay(&real_one).await;
            let (second, _second_refuses) = spawn_switchable_relay(&real_two).await;
            first_refuses.store(true, Ordering::SeqCst);

            let beacon_builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&second)))
                .alpns(vec![ALPN.to_vec()]);
            let beacon = beacon_builder
                .bind()
                .await
                .expect("bind the beacon endpoint");
            assert_eq!(
                home_of(&beacon).await,
                vec![second.clone()],
                "the home of the beacon"
            );
            let accepting = beacon.clone();
            let accept = n0future_task::spawn(async move {
                while let Some(incoming) = accepting.accept().await {
                    if let Ok(connection) = incoming.await {
                        n0future_task::spawn(async move {
                            connection.closed().await;
                        });
                    }
                }
            });
            // The joiner holds rung 0 only, and dials by an address that names both rungs.
            let joiner_builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&first)));
            let joiner = joiner_builder
                .bind()
                .await
                .expect("bind the joiner endpoint");
            let beacon_address = iroh::EndpointAddr::new(beacon.id());
            let address: iroh::EndpointAddr = beacon_address
                .with_relay_url(first.clone())
                .with_relay_url(second.clone());

            // What the event loop holds: the beacon, the parameters, and the rung that it applies.
            let mut params = beacon_params(beacon.id(), &second);
            let mut state = testing::fresh_state();
            let beacon_held = Rendezvous::for_test(beacon.clone());
            let generation = beacon_held.generation;
            let mut rendezvous = Some(beacon_held);
            let (rung_tx, mut rung_rx): (
                mpsc::UnboundedSender<RungDecision>,
                mpsc::UnboundedReceiver<RungDecision>,
            ) = mpsc::unbounded_channel();
            let (_stop, stopped) = watch::channel(());
            let list = [first.clone(), second.clone()];
            let decided_at: cell::Cell<Option<time::Instant>> = cell::Cell::new(None);

            let applying = async {
                while let Some(decision) = rung_rx.recv().await {
                    decided_at.set(Some(time::Instant::now()));
                    daemon::apply_rung_change(&mut state, &mut params, &mut rendezvous, decision);
                }
            };
            let following = async {
                // Rung 0 comes back after a second of dials against the beacon on rung 1.
                time::sleep(std_Duration::from_secs(1)).await;
                first_refuses.store(false, Ordering::SeqCst);
                super::follow_rung(
                    &beacon,
                    &list,
                    second.clone(),
                    return_times(std_Duration::from_secs(3)),
                    super::Mover {
                        rung_tx: &rung_tx,
                        generation,
                    },
                    Some(&stopped),
                )
                .await;
                let never: future::Pending<()> = future::pending();
                never.await;
            };
            let (reached, missed) = tokio::select! {
                dials = dial_through_a_return(&joiner, &address, ALPN, &decided_at) => dials,
                () = following => unreachable!("the follower never ends"),
                () = applying => unreachable!("the receiver never closes"),
            };
            let home: Vec<RelayUrl> = beacon.addr().relay_urls().cloned().collect();
            let closed = beacon.is_closed();
            let still_held = rendezvous.is_some();
            accept.abort();
            joiner.close().await;
            beacon.close().await;

            assert!(
                decided_at.get().is_some(),
                "the monitor never decided a return in 60 s"
            );
            assert!(
                reached > 10,
                "the joiner reached the beacon {reached} times only"
            );
            assert_eq!(
                missed, 0,
                "the joiner missed the beacon {missed} times in {reached} dials: it was closed for the return"
            );
            assert!(
                !closed && still_held,
                "the loop shed the beacon for a return"
            );
            assert_eq!(
                home,
                vec![first],
                "the beacon is not homed on rung 0 after the return"
            );
        });
    }

    /// **A peer on a healthy rung without QUIC address discovery is not evicted.**
    ///
    /// iroh measures a relay in an incremental net report by QUIC address discovery only. A rung
    /// without it, a tunnel rung or a plain `http://` rung, gets no latency there, so every second
    /// periodic report, every 20 to 26 s, has no preferred relay for one period. A liveness read
    /// that takes that as a dead rung evicts a healthy rung and walks the list.
    ///
    /// A measurement after a failure probes rung 0 with an endpoint of its own, and that endpoint
    /// is a new client key of the relay. The endpoint under test and the probe of the first
    /// measurement are the only other clients of rung 0, so a count of 2 says that the member
    /// judged its rung alive all the time.
    #[test]
    #[ignore = "60 s: waits for 2 periods of the net report of iroh"]
    fn a_peer_on_a_healthy_rung_without_qad_is_not_evicted() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (first, first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, _second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&first)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![first.clone(), second],
                first.clone(),
                return_times(std_Duration::from_hours(1)),
            );
            assert_eq!(home_of(&endpoint).await, vec![first], "the home relay");

            time::sleep(std_Duration::from_secs(60)).await;
            let clients = relay_clients(&first_server);
            endpoint.close().await;
            drop(follower.await);

            assert_eq!(
                clients, 2,
                "the endpoint judged its healthy rung dead and measured the list again: a probe endpoint joined rung 0"
            );
        });
    }

    /// **A home on rung 0 starts no return round; a later home starts one when it is due.**
    #[test]
    fn a_return_round_starts_only_below_a_later_home() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (silent, _held) = spawn_silent_rung().await;
            let mut times = return_times(std_Duration::from_hours(1));
            times.return_every = std_Duration::ZERO;
            let list = vec![silent.clone(), rung("later")];
            let now = time::Instant::now();

            let mut on_rung_0 = super::RungFollower::new(&list, silent, times, true, now);
            assert_eq!(
                on_rung_0.round_due(now),
                None,
                "rung 0 has no rung below it"
            );

            let mut on_rung_1 = super::RungFollower::new(&list, rung("later"), times, true, now);
            let below = on_rung_1
                .round_due(now)
                .expect("a due round of a later home starts");
            let mut round = Some(super::ReturnRound::spawn(below, times.probe));
            super::cancel_round(&mut round).await;
            assert!(round.is_none(), "a cancel ends the round");
        });
    }

    /// **A return round reports every lower rung that answers, not only the lowest.**
    #[test]
    fn a_return_round_reports_every_rung_that_answers() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (first, _first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (silent, _held) = spawn_silent_rung().await;
            let (third, _third_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (_stop, stopped) = watch::channel(());

            let answered = super::probe_lower_rungs(
                &[first.clone(), silent, third.clone()],
                std_Duration::from_secs(2),
                &stopped,
            )
            .await;

            assert_eq!(
                answered,
                vec![first, third],
                "the 2 live rungs answer, and the silent rung between them does not"
            );
        });
    }

    /// **A follower that is stopped acts on no return round that ended at the same time.**
    ///
    /// The event loop stops the monitor of a beacon that it sheds. A round that ended before the
    /// stop is read by the monitor after it, and a decision on it would move the registration of
    /// the beacon that the loop holds next. Both are ready: the stop must win, every time.
    #[test]
    fn a_stop_wins_over_a_return_round_that_ended_with_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::Disabled)
                .bind()
                .await
                .expect("bind an endpoint without a relay");
            let (stop, stopped) = watch::channel(());
            drop(stop);
            for pass in 0..64 {
                let task = n0future_task::spawn(async { (Vec::new(), time::Instant::now()) });
                let mut round = Some(super::ReturnRound {
                    stop: watch::channel(()).0,
                    task,
                });
                while !round.as_ref().is_some_and(|round| round.task.is_finished()) {
                    time::sleep(std_Duration::from_millis(1)).await;
                }

                let wake = super::next_wake(
                    std_Duration::from_hours(1),
                    &mut round,
                    &endpoint,
                    Some(&stopped),
                )
                .await;

                assert!(
                    matches!(wake, super::Wake::Ended),
                    "pass {pass}: the follower read a round after it was stopped"
                );
                super::cancel_round(&mut round).await;
            }
            endpoint.close().await;
        });
    }

    /// **A return round that is stopped ends at once, and closes its probes.**
    ///
    /// iroh logs an error for an endpoint that is dropped open, and the test fails on it.
    #[test]
    fn a_stopped_return_round_ends_at_once() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (one, _held_one) = spawn_silent_rung().await;
            let (two, _held_two) = spawn_silent_rung().await;
            let (stop, stopped) = watch::channel(());
            let stopping = async {
                time::sleep(std_Duration::from_millis(200)).await;
                drop(stop);
            };

            let started = time::Instant::now();
            let silent = [one, two];
            let (answered, ()) = tokio::join!(
                super::probe_lower_rungs(&silent, std_Duration::from_secs(30), &stopped),
                stopping
            );
            let took = started.elapsed();

            assert!(answered.is_empty(), "a stopped round reports no rung");
            assert!(
                took < std_Duration::from_secs(5),
                "the stopped round of 30 s probes took {took:?}"
            );
        });
    }

    /// **A beacon leaves a rung that dies silently, in the bound of a peer.**
    ///
    /// A relay that dies keeps its connection in the status for minutes, and `online()` reads that
    /// status, so a beacon that asks `online()` only stays on the dead rung while the peers move.
    /// The net report finds the dead relay at its next run, every 20 to 26 s.
    #[test]
    #[ignore = "60 s: waits for a net report of iroh to find the dead relay"]
    fn a_beacon_leaves_a_rung_that_dies_silently() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Failed to connect to relay server",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Lost connection to relay server",
            );
            let (first, first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, _second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&first)));
            let endpoint = builder.bind().await.expect("bind the beacon endpoint");
            assert_eq!(
                home_of(&endpoint).await,
                vec![first.clone()],
                "the first home relay"
            );
            let (rung_tx, mut rung_rx): (
                mpsc::UnboundedSender<RungDecision>,
                mpsc::UnboundedReceiver<RungDecision>,
            ) = mpsc::unbounded_channel();
            let (_stop, stopped) = watch::channel(());
            let list = [first.clone(), second.clone()];

            drop(first_server);
            let published = time::timeout(
                std_Duration::from_secs(60),
                super::follow_rung(
                    &endpoint,
                    &list,
                    first,
                    return_times(std_Duration::from_hours(1)),
                    super::Mover {
                        rung_tx: &rung_tx,
                        generation: super::Generation::next(),
                    },
                    Some(&stopped),
                ),
            )
            .await;
            endpoint.close().await;

            assert!(
                published.is_ok(),
                "the beacon stayed on its dead rung for 60 s"
            );
            let decision: Option<RungDecision> = rung_rx.try_recv().ok();
            assert_eq!(
                decision.and_then(|decision| decision.rung),
                Some(second),
                "the beacon moves to rung 1"
            );
        });
    }

    /// **A slow return round does not hold back the liveness read of the home rung.**
    ///
    /// Rung 0 accepts connections and never answers, so each return round waits its full probe
    /// window of 8 s. While a round runs, the home rung starts to refuse the relay connection.
    /// The beacon must judge it dead within 2 reads, not after the round: then the walk of 8 s
    /// finds rung 2, about 10 s after the refusal. A round that blocks the reads adds its 8 s.
    #[test]
    #[ignore = "25 s: waits for a return round and a walk of 8 s each"]
    fn a_slow_return_round_does_not_hold_back_the_liveness_read() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Failed to connect to relay server",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Lost connection to relay server",
            );
            let (silent, _held) = spawn_silent_rung().await;
            let (real, _real_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (front, half_open) = spawn_switchable_relay(&real).await;
            let (third, _third_server) = test_relay::spawn_plain().await.expect("a local relay");
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&front)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            let list = vec![silent, front.clone(), third.clone()];
            let times = super::HomingTimes {
                probe: std_Duration::from_secs(8),
                interval: std_Duration::from_secs(1),
                return_every: std_Duration::from_secs(1),
                return_backoff_max: std_Duration::from_hours(1),
                return_hold: std_Duration::from_hours(1),
                settle: std_Duration::from_secs(10),
                remeasure: std_Duration::from_hours(1),
                jitter: super::Jitter::OFF,
            };
            let (rung_tx, mut rung_rx): (mpsc::UnboundedSender<RungDecision>, _) =
                mpsc::unbounded_channel();
            let (of_endpoint, rung) = (endpoint.clone(), front.clone());
            let follower = n0future_task::spawn(async move {
                let mover = super::Mover {
                    rung_tx: &rung_tx,
                    generation: super::Generation::next(),
                };
                super::follow_rung(&of_endpoint, &list, rung, times, mover, None).await;
            });
            assert_eq!(
                home_of(&endpoint).await,
                vec![front],
                "the first home relay"
            );
            // The first return round starts after 1 s and runs until about 9 s.
            time::sleep(std_Duration::from_secs(3)).await;

            half_open.store(true, Ordering::SeqCst);
            let refused_at = time::Instant::now();
            let published = time::timeout(std_Duration::from_secs(30), rung_rx.recv()).await;
            let took = refused_at.elapsed();
            endpoint.close().await;
            drop(follower.await);

            let decision = published.ok().flatten();
            assert_eq!(
                decision.and_then(|decision| decision.rung),
                Some(third),
                "the beacon never left the refusing rung"
            );
            assert!(
                took < std_Duration::from_secs(13),
                "the beacon left the refusing rung {took:?} after the refusal: the round held \
                 back the liveness read"
            );
        });
    }

    /// The warnings of a test whose rungs refuse the relay connection on purpose.
    fn allow_refused_rung_warnings() {
        ::habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
        ::habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Failed to connect to relay server",
        );
        ::habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Lost connection to relay server",
        );
    }

    /// **A walk that finds no rung keeps the follower of a peer alive.**
    ///
    /// Both rungs refuse connections, as in a full outage (a sleep, Wi-Fi off). The walk finds no
    /// rung. The follower must stay on its rung and go on, or the peer never leaves a dead rung
    /// again, and never returns to a lower one.
    #[test]
    fn a_walk_that_finds_no_rung_keeps_the_follower_alive() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            let first = refused_rung();
            let (second, walk_probes) = spawn_closing_rung().await;
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&first)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            let before = walks_ended();
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![first.clone(), second],
                first,
                return_times(std_Duration::from_hours(1)),
            );

            // The first walk finds no rung. The follower walks again only if it went on: it needs 2
            // more failed reads for a second walk.
            time::timeout(std_Duration::from_secs(60), wait_for_walks(before, 2))
                .await
                .expect("the follower did not walk twice in 60 s");
            let alive = !follower.is_finished();
            let walked = walk_probes.load(Ordering::SeqCst);
            endpoint.close().await;
            drop(follower.await);

            assert!(
                walked > 0,
                "no walk probed the last rung, so the test proves nothing"
            );
            assert!(alive, "the follower ended while its endpoint was open");
        });
    }

    /// **After a walk that finds no rung, a peer moves to the first rung that comes back.**
    #[test]
    #[ignore = "20 s: waits for a walk with no rung, then for the next one"]
    fn a_peer_moves_to_a_rung_that_comes_back_after_a_full_outage() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            let (real_one, _real_one_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (real_two, _real_two_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (first, first_refuses) = spawn_switchable_relay(&real_one).await;
            let (second, second_refuses) = spawn_switchable_relay(&real_two).await;
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&first)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            let before = walks_ended();
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![first.clone(), second.clone()],
                first.clone(),
                return_times(std_Duration::from_hours(1)),
            );
            assert_eq!(
                home_of(&endpoint).await,
                vec![first],
                "the first home relay"
            );

            first_refuses.store(true, Ordering::SeqCst);
            second_refuses.store(true, Ordering::SeqCst);
            // 2 failed reads and a walk of refused rungs: the walk finds no rung. Rung 1 comes back
            // only after that walk ended, so that the move needs the walk after it.
            time::timeout(std_Duration::from_secs(60), wait_for_walks(before, 1))
                .await
                .expect("no walk ended in 60 s");
            second_refuses.store(false, Ordering::SeqCst);
            let moved = time::timeout(
                std_Duration::from_secs(30),
                home_becomes(&endpoint, &second),
            )
            .await;
            endpoint.close().await;
            drop(follower.await);

            assert!(
                moved.is_ok(),
                "the peer stayed on its dead rung after rung 1 came back"
            );
        });
    }

    /// **A walk that finds no rung does not demote the beacon.**
    ///
    /// The peers stay on their rung through a short full outage, and so does the beacon: it
    /// publishes no `None`, which would make the event loop rebuild it with no relay and wait out
    /// the backoff of the relay-less monitor (30 s to 5 min). When a rung comes back, the beacon
    /// publishes it.
    #[test]
    #[ignore = "20 s: waits for a walk with no rung, then for the next one"]
    fn a_walk_that_finds_no_rung_does_not_demote_the_beacon() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            let (real_one, _real_one_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (real_two, _real_two_server) =
                test_relay::spawn_plain().await.expect("a local relay");
            let (first, first_refuses) = spawn_switchable_relay(&real_one).await;
            let (second, second_refuses) = spawn_switchable_relay(&real_two).await;
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&first)));
            let endpoint = builder.bind().await.expect("bind the beacon endpoint");
            assert_eq!(
                home_of(&endpoint).await,
                vec![first.clone()],
                "the first home relay"
            );
            let (rung_tx, mut rung_rx): (
                mpsc::UnboundedSender<RungDecision>,
                mpsc::UnboundedReceiver<RungDecision>,
            ) = mpsc::unbounded_channel();
            let (_stop, stopped) = watch::channel(());
            let list = [first.clone(), second.clone()];

            let before = walks_ended();
            first_refuses.store(true, Ordering::SeqCst);
            second_refuses.store(true, Ordering::SeqCst);
            let following = super::follow_rung(
                &endpoint,
                &list,
                first.clone(),
                return_times(std_Duration::from_hours(1)),
                super::Mover {
                    rung_tx: &rung_tx,
                    generation: super::Generation::next(),
                },
                Some(&stopped),
            );
            tokio::pin!(following);
            // The follower ends in the outage, or its first walk ends and finds no rung. The test
            // polls `following`, so the walk runs here.
            let ended_early = tokio::select! {
                () = &mut following => true,
                waited = time::timeout(std_Duration::from_secs(60), wait_for_walks(before, 1)) => {
                    waited.expect("no walk ended in 60 s");
                    false
                }
            };
            let early: Option<RungDecision> = rung_rx.try_recv().ok();
            let published_early = early.is_some();
            let held: RungDecision = early.unwrap_or_default();
            second_refuses.store(false, Ordering::SeqCst);
            let later = if ended_early {
                false
            } else {
                time::timeout(std_Duration::from_secs(30), &mut following)
                    .await
                    .is_ok()
            };
            endpoint.close().await;

            assert!(!ended_early, "the beacon follower ended in the outage");
            assert!(
                !published_early,
                "the beacon published {held:?} in the outage"
            );
            assert!(later, "the beacon never left its dead rung");
            let decision: Option<RungDecision> = rung_rx.try_recv().ok();
            assert_eq!(
                decision.and_then(|decision| decision.rung),
                Some(second),
                "the beacon publishes the rung that came back"
            );
        });
    }

    /// A relay URL in front of `real`. While the flag is off, it forwards every connection. When
    /// the flag turns on, it cuts the open connections, still forwards a plain request, and
    /// refuses the relay upgrade with 403.
    async fn spawn_switchable_relay(real: &RelayUrl) -> (RelayUrl, Arc<AtomicBool>) {
        let (url, full, _refused) = spawn_relay_front(real, true).await;
        (url, full)
    }

    /// A relay URL in front of `real` that is full once the flag turns on: it keeps the open
    /// connections, and refuses the relay upgrade of a new one with 403. Also returns the count of
    /// the upgrades that it refused.
    // The flag and the count are shared between the fake relay and the test.
    async fn spawn_filling_relay(real: &RelayUrl) -> (RelayUrl, Arc<AtomicBool>, Arc<AtomicUsize>) {
        spawn_relay_front(real, false).await
    }

    // The flag is shared between the fake relay and the test.
    async fn spawn_relay_front(
        real: &RelayUrl,
        cuts: bool,
        // The flag and the count are shared between the fake relay and the test.
    ) -> (RelayUrl, Arc<AtomicBool>, Arc<AtomicUsize>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, copy_bidirectional};
        let host = real.host_str().expect("the relay URL has a host");
        let real_port = real.port().expect("the relay URL has a port");
        let upstream = format!("{host}:{real_port}");
        let listener: AsyncListener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free loopback port");
        let address = listener.local_addr().expect("the bound address");
        let port: u16 = address.port();
        // The flag is shared with the connection tasks of the fake relay and with the test.
        let half_open = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&half_open);
        // The count is shared with the connection tasks of the fake relay and with the test.
        let refused = Arc::new(AtomicUsize::new(0));
        let refusals = Arc::clone(&refused);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _peer)) = listener.accept().await else {
                    return;
                };
                let flag = Arc::clone(&flag);
                let upstream = upstream.clone();
                let refusals = Arc::clone(&refusals);
                tokio::spawn(async move {
                    if !flag.load(Ordering::SeqCst) {
                        let Ok(mut onward) = TcpStream::connect(&upstream).await else {
                            return;
                        };
                        tokio::select! {
                            _copied = copy_bidirectional(&mut stream, &mut onward) => {}
                            () = async {
                                while !(cuts && flag.load(Ordering::SeqCst)) {
                                    time::sleep(std_Duration::from_millis(100)).await;
                                }
                            } => {}
                        }
                        return;
                    }
                    let mut request = [0_u8; 2048];
                    let request_len = stream.read(&mut request).await.unwrap_or(0);
                    let upgrade = request[..request_len]
                        .windows(7)
                        .any(|window| window.eq_ignore_ascii_case(b"upgrade"));
                    if upgrade {
                        refusals.fetch_add(1, Ordering::SeqCst);
                        let reply = "HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                        drop(stream.write_all(reply.as_bytes()).await);
                        return;
                    }
                    // A plain request, like the probe of the net report, gets the real answer.
                    let Ok(mut onward) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    drop(onward.write_all(&request[..request_len]).await);
                    drop(copy_bidirectional(&mut stream, &mut onward).await);
                });
            }
        });
        let url = format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses");
        (url, half_open, refused)
    }

    /// **A measurement in flight ends once its endpoint closes.** A periodic measurement of a live
    /// home waits the whole probe for each relay, so a silent one holds it for 30 s.
    #[test]
    fn a_measurement_in_flight_stops_when_its_endpoint_closes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (home, _home_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (silent, listener) = spawn_counting_silent_rung().await;
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&home)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            home_of(&endpoint).await;
            let mut times = measure_times(std_Duration::from_secs(5));
            times.probe = std_Duration::from_secs(30);
            let follower = follow_from(endpoint.clone(), vec![home.clone(), silent], home, times);
            // The measurement of the start gives up on the silent relay 1 s after the home
            // answers, and the periodic one starts 5 s after that.
            time::sleep(std_Duration::from_secs(3)).await;
            let of_the_start = listener.load(Ordering::SeqCst);
            let periodic = async {
                while listener.load(Ordering::SeqCst) == of_the_start {
                    time::sleep(std_Duration::from_millis(50)).await;
                }
            };
            time::timeout(std_Duration::from_secs(20), periodic)
                .await
                .expect("a periodic measurement probes the silent relay");

            endpoint.close().await;
            let ended = time::timeout(std_Duration::from_secs(5), follower).await;

            assert!(
                ended.is_ok(),
                "the measurement went on after its endpoint closed"
            );
        });
    }

    /// [`spawn_silent_rung`] with the count of the connections that it accepted.
    async fn spawn_counting_silent_rung() -> (RelayUrl, Arc<AtomicUsize>) {
        let listener: AsyncListener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free loopback port");
        let address = listener.local_addr().expect("the bound address");
        let port = address.port();
        // The count is shared with the accept task and with the test.
        let accepted = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&accepted);
        tokio::spawn(async move {
            let mut held: Vec<TcpStream> = Vec::new();
            while let Ok((stream, _peer)) = listener.accept().await {
                held.push(stream);
                counted.fetch_add(1, Ordering::SeqCst);
            }
        });
        let url = format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses");
        (url, accepted)
    }

    /// A relay URL on a local port that accepts connections and never answers.
    async fn spawn_silent_rung() -> (RelayUrl, JoinHandle<()>) {
        let listener: AsyncListener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free loopback port");
        let address = listener.local_addr().expect("the bound address");
        let port: u16 = address.port();
        let holder = tokio::spawn(async move {
            let mut held: Vec<TcpStream> = Vec::new();
            while let Ok((stream, _peer)) = listener.accept().await {
                held.push(stream);
            }
        });
        let url = format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses");
        (url, holder)
    }

    /// **A walk after a false failure of a live rung can stay on it.**
    ///
    /// Under load the net report drops the preferred relay of a live rung for two intervals. The
    /// walk that follows must probe that rung too: if it answers, the endpoint stays. A walk that
    /// skips it makes every false failure a move, for good. Only the first walk of a rung that
    /// never connected leaves it out, to save the wait of a probe that cannot answer.
    #[test]
    fn a_walk_after_a_false_failure_probes_the_current_rung_too() {
        let _guard = ::habilis_network_test_tracing::init();
        let first = rung("first.example");
        let second = rung("second.example");
        let list = vec![first.clone(), second.clone()];

        assert_eq!(
            super::rungs_to_walk(&list, &first, false),
            list,
            "the walk of a rung that connected probes the whole list"
        );
        assert_eq!(
            super::rungs_to_walk(&list, &first, true),
            vec![second],
            "the first walk of a rung that never connected leaves it out"
        );
    }

    /// How many walks of followers ended on this thread so far.
    fn walks_ended() -> usize {
        super::WALKS_ENDED.with(cell::Cell::get)
    }

    /// Wait until `count` more walks than `before` ended, whatever they found. A walk is over when
    /// its verdict is known, so a rung that comes back after this cannot change it.
    async fn wait_for_walks(before: usize, count: usize) {
        while walks_ended() < before + count {
            time::sleep(std_Duration::from_millis(50)).await;
        }
    }

    /// Wait until the home relay of the endpoint is `rung`, and holds its connection. The endpoint names its home before
    /// it connects, so a test that closes it on the name alone can cut the handshake, and the relay warns.
    async fn home_becomes(endpoint: &iroh::Endpoint, rung: &RelayUrl) {
        loop {
            let home: Vec<RelayUrl> = endpoint.addr().relay_urls().cloned().collect();
            let connected = super::home_connected(&endpoint.home_relay_status().get(), rung);
            if home == [rung.clone()] && connected {
                return;
            }
            time::sleep(std_Duration::from_millis(500)).await;
        }
    }

    /// How many distinct endpoints connected to a relay as clients. A probe endpoint of a walk is
    /// a new one each time.
    fn relay_clients(server: &Server) -> u64 {
        server.metrics().server.unique_client_keys.get()
    }

    /// How many HTTP connections a relay accepted. An endpoint that holds a relay in its map
    /// connects to it to measure the latency, even when it does not home on it.
    fn http_connections(server: &Server) -> u64 {
        server.metrics().server.http_connections.get()
    }

    /// A relay URL on a local port that accepts each connection, counts it, and closes it at once.
    /// The endpoint holds only its own rung, so each connection to this rung is a probe of a walk.
    async fn spawn_closing_rung() -> (RelayUrl, Arc<AtomicUsize>) {
        let listener: AsyncListener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free loopback port");
        let address = listener.local_addr().expect("the bound address");
        let port: u16 = address.port();
        // The count is shared with the accept task and with the test.
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        n0future_task::spawn(async move {
            while let Ok((stream, _peer)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                drop(stream);
            }
        });
        let url = format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses");
        (url, accepted)
    }

    /// How many connections a closing rung ([`spawn_closing_rung`]) accepted, with 1 of our own as
    /// the last. The rung accepts in turn, so each earlier connection is in the count once ours is
    /// closed.
    async fn accepted_up_to_now(rung: &RelayUrl, accepted: &AtomicUsize) -> usize {
        use tokio::io::AsyncReadExt as _;
        let port = rung.port().expect("the rung URL has a port");
        let mut own = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .expect("the rung accepts");
        let mut nothing = Vec::new();
        drop(own.read_to_end(&mut nothing).await);
        accepted.load(Ordering::SeqCst)
    }

    /// **A peer endpoint homes on the fastest relay that accepts it.** The relay of rung 1 is as
    /// near, but it is full: it answers a plain request and refuses the relay connection.
    #[test]
    fn a_peer_endpoint_homes_on_the_fastest_relay_that_is_not_full() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Failed to connect to relay server",
            );
            // The choice of the relay ends the probe of a slower one, also in the middle of its handshake.
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (far, _far_server) = test_relay::spawn_plain().await.expect("a local relay");
            let far = spawn_slow_relay(&far, std_Duration::from_millis(400)).await;
            let (behind, _full_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (full, refuses) = spawn_switchable_relay(&behind).await;
            refuses.store(true, Ordering::SeqCst);
            let (near, _near_server) = test_relay::spawn_plain().await.expect("a local relay");

            let endpoint = build_peer_endpoint(&lookups_on(vec![far, full, near.clone()]))
                .await
                .expect("a peer endpoint");

            let moved =
                time::timeout(std_Duration::from_secs(15), home_becomes(&endpoint, &near)).await;
            endpoint.close().await;
            assert!(moved.is_ok(), "the endpoint is not on the fastest relay");
        });
    }

    /// The blob server, whose ticket hands out the address of its endpoint.
    #[cfg(feature = "blob")]
    mod blob_tickets {
        use std::net::{Ipv4Addr, UdpSocket};
        use std::sync::atomic::Ordering;
        use std::time::Duration as std_Duration;
        use std::{env, fs};

        use iroh::RelayUrl;
        use n0_future::time::Instant;
        use tokio::time;

        use super::{
            allow_refused_rung_warnings, home_of, lookups_on, refused_rung, spawn_filling_relay,
            spawn_slow_relay,
        };
        use crate::blob::{BlobServer, ContentId};
        use crate::lookup::relay::{self, speed_book};
        use crate::lookup::{build_peer_endpoint, test_relay};
        use crate::transport::PayloadPath;

        /// Makes `relay` ask for QUIC address discovery on a port that never answers, for as long as
        /// the returned socket lives.
        fn silence_qad(relay: &RelayUrl) -> UdpSocket {
            let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free loopback port");
            let port = silent.local_addr().expect("the bound address").port();
            relay::TEST_QAD_PORTS.lock().push((relay.clone(), port));
            silent
        }

        /// An endpoint of `list` that homes on `home`, and is gone again, with its result kept.
        async fn warm_book(list: &[RelayUrl], home: &RelayUrl) {
            let warm = build_peer_endpoint(&lookups_on(list.to_vec()))
                .await
                .expect("an endpoint");
            assert_eq!(home_of(&warm).await, vec![home.clone()], "the kept choice");
            time::sleep(std_Duration::from_secs(2)).await;
            warm.close().await;
        }

        /// The relays of a blob ticket that a server mints right after its bind, and of one that it
        /// mints once its measurement is long over, with the time that the first one took.
        async fn ticket_relays(list: &[RelayUrl]) -> (Vec<RelayUrl>, Vec<RelayUrl>, std_Duration) {
            let asked = Instant::now();
            let run: u64 = rand::random();
            let scratch = env::temp_dir().join(format!("habilis-network-relay-ticket-{run}"));
            fs::create_dir_all(&scratch).expect("a scratch directory");
            let source = scratch.join("source");
            fs::write(&source, b"a ticket").expect("a source file");
            let server = BlobServer::start(
                lookups_on(list.to_vec()),
                scratch.join("spool"),
                None,
                PayloadPath::RelayAllowed,
            )
            .await
            .expect("a blob server");
            let content_id = ContentId::new("relay-ticket");
            let early = server
                .register(&source, content_id.clone())
                .await
                .expect("register");
            let took = asked.elapsed();
            time::sleep(std_Duration::from_secs(4)).await;
            let later = server
                .register(&source, content_id)
                .await
                .expect("register again");
            server.shutdown().await;
            drop(fs::remove_dir_all(&scratch));
            let early_relays: Vec<RelayUrl> = early.address.relay_urls().cloned().collect();
            let later_relays: Vec<RelayUrl> = later.address.relay_urls().cloned().collect();
            (early_relays, later_relays, took)
        }

        /// **A ticket minted right after the bind names the relay that the server stays on.** The
        /// server publishes nothing else, so a consumer behind a NAT reaches it by that relay alone.
        #[test]
        fn a_blob_ticket_minted_right_after_the_bind_names_the_relay_that_the_server_stays_on() {
            ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
                ::habilis_network_test_tracing::allow_warn(
                    "iroh_relay::server::http_server",
                    "error accepting upgraded connection",
                );
                let (behind, _slow_server) =
                    test_relay::spawn_plain().await.expect("a local relay");
                let slow = spawn_slow_relay(&behind, std_Duration::from_millis(400)).await;
                let (fast, _fast_server) = test_relay::spawn_plain().await.expect("a local relay");
                let list = [slow, fast.clone()];

                let (cold, cold_later, _) = ticket_relays(&list).await;
                // The process now holds the result of the measurement.
                let (warm, warm_later, _) = ticket_relays(&list).await;

                assert_eq!(
                    cold_later,
                    vec![fast.clone()],
                    "cold, after the measurement"
                );
                assert_eq!(cold, cold_later, "cold, right after the bind");
                assert_eq!(warm_later, vec![fast], "warm, after the measurement");
                assert_eq!(warm, warm_later, "warm, right after the bind");
            });
        }

        /// **A kept result whose relay is full by now does not keep a ticket without a relay.**
        /// The result serves the next endpoint at once, and that relay refuses it. The probe
        /// beside it is refused at once, so the ticket only waits for the next measurement.
        #[test]
        fn a_blob_ticket_names_a_relay_that_accepts_when_the_kept_one_is_full() {
            ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
                allow_refused_rung_warnings();
                ::habilis_network_test_tracing::allow_warn(
                    "iroh_relay::server::http_server",
                    "error accepting upgraded connection",
                );
                let (behind, _near_server) = test_relay::spawn_plain().await.expect("a relay");
                let (near, full, _refused) = spawn_filling_relay(&behind).await;
                let (far, _far_server) = test_relay::spawn_plain().await.expect("a relay");
                let far = spawn_slow_relay(&far, std_Duration::from_millis(100)).await;
                let list = [far.clone(), near.clone()];
                warm_book(&list, &near).await;

                full.store(true, Ordering::SeqCst);
                let (early, later, took) = ticket_relays(&list).await;

                assert_eq!(
                    early,
                    vec![far.clone()],
                    "the ticket names a relay that accepts"
                );
                assert_eq!(later, vec![far], "and the server stays on it");
                assert!(
                    took < std_Duration::from_secs(3),
                    "the ticket waited for the full relay: {took:?}"
                );
            });
        }

        /// **A kept relay that is slow to become the home is not left for it.** From a network
        /// that blocks UDP a good relay is the home only once QUIC address discovery gave up.
        #[test]
        fn a_kept_relay_that_is_slow_to_become_home_stays_and_stays_trusted() {
            ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
                let (near, _near_server) = test_relay::spawn_plain().await.expect("a relay");
                let (far, _far_server) = test_relay::spawn_plain().await.expect("a relay");
                let far = spawn_slow_relay(&far, std_Duration::from_millis(400)).await;
                let list = [far, near.clone()];
                warm_book(&list, &near).await;
                let warmed = Instant::now();
                let _silent = silence_qad(&near);

                let (early, later, took) = ticket_relays(&list).await;

                assert!(
                    took >= std_Duration::from_millis(2500),
                    "the premise: the home waits for discovery, {took:?}"
                );
                assert_eq!(early, vec![near.clone()], "the ticket names the kept relay");
                assert_eq!(later, vec![near], "and the server stays on it");
                assert!(speed_book::has_kept(&list, None), "the result is trusted");
                assert!(
                    !speed_book::has_kept(&list, Some(warmed)),
                    "and nothing was measured again"
                );
            });
        }

        /// **With the first relay down, a ticket still names a relay.** A server waits
        /// `MINT_ONLINE_WAIT` for its home before it serves.
        #[test]
        fn a_blob_ticket_names_a_live_relay_when_the_first_relay_is_down() {
            ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
                allow_refused_rung_warnings();
                ::habilis_network_test_tracing::allow_warn(
                    "iroh_relay::server::http_server",
                    "error accepting upgraded connection",
                );
                let (live, _live_server) = test_relay::spawn_plain().await.expect("a local relay");

                let (early, _later, _took) = ticket_relays(&[refused_rung(), live.clone()]).await;

                assert_eq!(early, vec![live], "the ticket names the live relay");
            });
        }
    }

    /// **An endpoint that keeps its home stays on it while it lives, and leaves it once it fails.**
    /// The other relay is clearly faster at each measurement that a moving endpoint would make.
    #[test]
    fn an_endpoint_that_keeps_its_home_leaves_it_only_when_it_fails() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (behind, _home_server) = test_relay::spawn_plain().await.expect("a local relay");
            let behind = spawn_slow_relay(&behind, std_Duration::from_millis(600)).await;
            let (home, dead) = spawn_switchable_relay(&behind).await;
            let (near, _near_server) = test_relay::spawn_plain().await.expect("a local relay");
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&home)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            home_of(&endpoint).await;
            let follower = {
                let (endpoint, list) = (endpoint.clone(), vec![home.clone(), near.clone()]);
                let (rung, times) = (home.clone(), measure_times(std_Duration::from_secs(1)));
                let policy = HomePolicy::KeepUntilFailed;
                tokio::spawn(async move {
                    super::follow_peer(&endpoint, &list, rung, policy, times).await;
                })
            };
            time::sleep(std_Duration::from_secs(8)).await;
            let while_alive = home_of(&endpoint).await;

            dead.store(true, Ordering::SeqCst);
            let moved =
                time::timeout(std_Duration::from_secs(30), home_becomes(&endpoint, &near)).await;
            endpoint.close().await;
            drop(follower.await);

            assert_eq!(while_alive, vec![home], "it left a live home for speed");
            assert!(moved.is_ok(), "it stayed on a home that failed");
        });
    }

    /// Wait until the speed probes of `endpoints` peer endpoints reached a later relay and ended, so
    /// that each endpoint had the choice to move there.
    async fn wait_for_speed_probes(server: &Server, endpoints: u64) {
        let metrics = &server.metrics().server;
        let ended = async {
            while metrics.disconnects.get() < endpoints {
                time::sleep(std_Duration::from_millis(20)).await;
            }
        };
        time::timeout(std_Duration::from_secs(15), ended)
            .await
            .expect("each endpoint probes the later relay within 15 s");
        time::sleep(std_Duration::from_millis(500)).await;
    }

    /// Times for a test of the measurements of a peer endpoint: short liveness reads, and a
    /// measurement every `remeasure`.
    fn measure_times(remeasure: std_Duration) -> super::HomingTimes {
        super::HomingTimes {
            remeasure,
            ..return_times(std_Duration::from_hours(1))
        }
    }

    /// **A relay that was silent at the start becomes the home after the next measurement, once it
    /// is the fastest.**
    #[test]
    fn a_peer_endpoint_takes_a_relay_that_comes_back_at_the_next_measurement() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (slow, _slow_server) = test_relay::spawn_plain().await.expect("a local relay");
            let slow = spawn_slow_relay(&slow, std_Duration::from_millis(400)).await;
            let (behind, _back_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (back, silent) = spawn_switchable_relay(&behind).await;
            silent.store(true, Ordering::SeqCst);
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&slow)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![slow.clone(), back.clone()],
                slow.clone(),
                measure_times(std_Duration::from_secs(3)),
            );
            home_of(&endpoint).await;
            time::sleep(std_Duration::from_secs(2)).await;
            let before = home_of(&endpoint).await;

            silent.store(false, Ordering::SeqCst);
            let moved =
                time::timeout(std_Duration::from_secs(20), home_becomes(&endpoint, &back)).await;
            endpoint.close().await;
            drop(follower.await);

            assert_eq!(before, vec![slow], "the silent relay is not the home");
            assert!(moved.is_ok(), "the relay that came back is not the home");
        });
    }

    /// **After its home relay dies, a peer endpoint goes to the fastest live relay, not to the next
    /// one of the list.**
    #[test]
    fn a_peer_endpoint_goes_to_the_fastest_live_relay_when_its_home_dies() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (behind, _home_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (home, dead) = spawn_switchable_relay(&behind).await;
            let (far, _far_server) = test_relay::spawn_plain().await.expect("a local relay");
            let far = spawn_slow_relay(&far, std_Duration::from_millis(600)).await;
            let (near, _near_server) = test_relay::spawn_plain().await.expect("a local relay");
            // Slower than the home, so the home stays while it lives.
            let near = spawn_slow_relay(&near, std_Duration::from_millis(200)).await;
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&home)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![home.clone(), far, near.clone()],
                home.clone(),
                measure_times(std_Duration::from_hours(1)),
            );
            home_of(&endpoint).await;
            time::sleep(std_Duration::from_secs(2)).await;
            let before = home_of(&endpoint).await;

            dead.store(true, Ordering::SeqCst);
            let moved =
                time::timeout(std_Duration::from_secs(30), home_becomes(&endpoint, &near)).await;
            endpoint.close().await;
            drop(follower.await);

            assert_eq!(before, vec![home], "the home before it dies");
            assert!(
                moved.is_ok(),
                "the endpoint is not on the fastest live relay"
            );
        });
    }

    /// **2 peer endpoints with one list measure it once, and an endpoint that is built while the
    /// result is fresh measures nothing.**
    #[test]
    fn peer_endpoints_with_one_list_share_one_measurement() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (first, _first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let lookups = lookups_on(vec![first, second]);
            let (one, two) =
                tokio::join!(build_peer_endpoint(&lookups), build_peer_endpoint(&lookups));
            let (one, two) = (one.expect("a peer endpoint"), two.expect("a peer endpoint"));
            wait_for_speed_probes(&second_server, 1).await;
            time::sleep(std_Duration::from_secs(1)).await;
            let together = relay_clients(&second_server);

            let later = build_peer_endpoint(&lookups)
                .await
                .expect("a peer endpoint");
            time::sleep(std_Duration::from_secs(2)).await;
            let after = relay_clients(&second_server);
            one.close().await;
            two.close().await;
            later.close().await;

            assert_eq!(together, 1, "2 endpoints built together probe once");
            assert_eq!(after, 1, "an endpoint with a fresh result probes nothing");
        });
    }

    /// **A member stays on a relay that is full for new clients, while its connection is up.** The
    /// probe of a measurement is a new client, so it gets no answer from such a relay.
    #[test]
    fn a_peer_endpoint_stays_on_its_live_home_when_the_home_is_full() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (behind, _home_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (home, full, refused) = spawn_filling_relay(&behind).await;
            let (other, _other_server) = test_relay::spawn_plain().await.expect("a local relay");
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&home)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            home_of(&endpoint).await;
            // Full before the follower starts: a measurement that finds the home open can move the
            // member to the other relay, which is the faster one, as the home sits behind a front.
            full.store(true, Ordering::SeqCst);
            let before = walks_ended();
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![home.clone(), other],
                home.clone(),
                measure_times(std_Duration::from_secs(1)),
            );
            // Several measurements, each with a silent probe of the home.
            time::sleep(std_Duration::from_secs(9)).await;
            let after = home_of(&endpoint).await;
            let walks = walks_ended() - before;
            endpoint.close().await;
            drop(follower.await);

            let probes = refused.load(Ordering::SeqCst);
            assert!(probes >= 2, "the full home refused {probes} probes");
            assert_eq!(after, vec![home], "the member left its live home");
            assert_eq!(walks, 0, "the home counted as failed");
        });
    }

    /// **A periodic measurement leaves a live home that is slow.** The home answers 2 s after the
    /// other relay, past the window of the first measurement.
    #[test]
    fn a_peer_endpoint_leaves_a_live_home_that_is_slow_at_a_periodic_measurement() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (behind, _home_server) = test_relay::spawn_plain().await.expect("a local relay");
            let home = spawn_slow_relay(&behind, std_Duration::from_secs(2)).await;
            let (near, _near_server) = test_relay::spawn_plain().await.expect("a local relay");
            let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&home)));
            let endpoint = builder.bind().await.expect("bind the endpoint");
            home_of(&endpoint).await;
            let times = super::HomingTimes {
                probe: std_Duration::from_secs(8),
                ..measure_times(std_Duration::from_secs(1))
            };
            let follower: JoinHandle<()> = follow_from(
                endpoint.clone(),
                vec![home, near.clone()],
                home_of(&endpoint).await.remove(0),
                times,
            );

            let moved =
                time::timeout(std_Duration::from_secs(25), home_becomes(&endpoint, &near)).await;
            endpoint.close().await;
            drop(follower.await);
            assert!(moved.is_ok(), "the member stayed on its slow home");
        });
    }

    /// A relay URL on a local port that refuses connections.
    fn refused_rung() -> RelayUrl {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free loopback port");
        let port = socket.local_addr().expect("the bound address").port();
        drop(socket);
        format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses")
    }

    fn lookups_on(list: Vec<RelayUrl>) -> LookupOpts {
        let mut lookups = LookupOpts::loopback();
        lookups.relay_lookup = RelayChoice::Custom(list);
        lookups
    }

    /// **A default peer endpoint homes on a default rung and learns its public address.**
    ///
    /// Every default rung is direct: it answers QUIC address discovery, so the net report has a
    /// public address and `udp_v4`. This test needs the internet.
    #[test]
    #[ignore = "needs the internet, and the relays of the default list deployed: it builds a peer endpoint on the default list"]
    fn a_default_peer_endpoint_homes_on_a_default_rung_and_has_a_public_address() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let endpoint = build_peer_endpoint(&LookupOpts::new(RelayChoice::Pinned))
                .await
                .expect("a peer endpoint");
            let home = home_of(&endpoint).await;
            time::sleep(std_Duration::from_secs(5)).await;
            let mut net_report = endpoint.net_report();
            let report = net_report
                .get()
                .expect("a net report 5 s after the endpoint is online");
            let global_v4 = report.global_v4;
            let udp_v4 = report.udp_v4;
            endpoint.close().await;

            assert!(
                matches!(&home[..], [rung] if DEFAULT_RELAY_LIST_URLS.contains(rung)),
                "the home relay is not one default rung: {home:?}"
            );
            assert!(udp_v4, "the net report has no udp_v4");
            assert!(global_v4.is_some(), "the net report has no public address");
        });
    }

    #[test]
    fn a_peer_endpoint_homes_on_rung_0_when_rung_0_is_up() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (first, _first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let endpoint = build_peer_endpoint(&lookups_on(vec![first.clone(), second]))
                .await
                .expect("a peer endpoint");

            wait_for_speed_probes(&second_server, 1).await;
            assert_eq!(home_of(&endpoint).await, vec![first], "the home relay");
            endpoint.close().await;
        });
    }

    /// The walk probes every rung at once, so its own throwaway probe endpoints reach every
    /// rung. The 2 live relays are equally near, so either one can be the home. The endpoint itself must hold no rung but its home: an endpoint that holds a relay
    /// in its map probes it in each net report, every 20 to 26 s. So the count of the other relay
    /// is read once the endpoint is home and the walk has closed its probes, and must not grow
    /// over one net report period.
    #[test]
    #[ignore = "40 s: waits for the probe budget of the dead rung, then one net report period"]
    fn a_peer_endpoint_homes_on_one_live_rung_when_rung_0_is_down() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // Rung 0 refuses connections on purpose, so the probe of its latency fails.
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            let (one, one_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (two, two_server) = test_relay::spawn_plain().await.expect("a local relay");
            let endpoint =
                build_peer_endpoint(&lookups_on(vec![refused_rung(), one.clone(), two.clone()]))
                    .await
                    .expect("a peer endpoint");

            // The endpoint can take the first live rung and then move to the other one.
            wait_for_speed_probes(&one_server, 1).await;
            wait_for_speed_probes(&two_server, 1).await;
            let home = home_of(&endpoint).await;
            let other_server = if home == [one.clone()] {
                &two_server
            } else {
                assert_eq!(home, [two], "the home relay is a live one");
                &one_server
            };
            let after_the_walk = http_connections(other_server);
            time::sleep(std_Duration::from_secs(30)).await;
            let later = http_connections(other_server);
            endpoint.close().await;
            assert_eq!(
                later, after_the_walk,
                "the relay that is not the home sees the endpoint after the walk"
            );
        });
    }

    #[test]
    #[ignore = "60 s: waits for the relay monitor to judge the rung dead and walk the list"]
    fn a_peer_endpoint_moves_to_the_next_rung_when_its_rung_dies() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // Killing the home rung is the point of the test, so its probes and sockets fail.
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh_relay::server::http_server",
                "error accepting upgraded connection",
            );
            let (first, first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, _second_server) = test_relay::spawn_plain().await.expect("a local relay");
            let endpoint = build_peer_endpoint(&lookups_on(vec![first.clone(), second.clone()]))
                .await
                .expect("a peer endpoint");
            assert_eq!(
                home_of(&endpoint).await,
                vec![first],
                "the first home relay"
            );

            drop(first_server);

            let moved = time::timeout(
                std_Duration::from_secs(120),
                home_becomes(&endpoint, &second),
            )
            .await;
            endpoint.close().await;
            assert!(moved.is_ok(), "the endpoint never moved to the next rung");
        });
    }

    /// **The member and the blob endpoint share one measurement, and so one home.**
    ///
    /// The first relay of the list closes each connection, so no endpoint homes on it and only a
    /// measurement connects to it. An endpoint has its home after its measurement closed its probes,
    /// so a count that grows after the first home is a second measurement.
    #[test]
    fn the_member_and_the_blob_endpoint_share_one_home_rung() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            allow_refused_rung_warnings();
            let (closing, accepted) = spawn_closing_rung().await;
            let (fast, _fast_server) = test_relay::spawn_plain().await.expect("a local relay");
            let lookups = lookups_on(vec![closing.clone(), fast.clone()]);
            let blob = build_peer_endpoint(&lookups)
                .await
                .expect("a blob endpoint");
            assert_eq!(
                home_of(&blob).await,
                vec![fast.clone()],
                "the blob endpoint"
            );
            let measured = accepted_up_to_now(&closing, &accepted).await;
            assert!(measured > 1, "the measurement asked each relay of the list");

            let (member, _handle) = build_peer_webrtc(&lookups, TransportOpts::default())
                .await
                .expect("a member endpoint");
            assert_eq!(home_of(&member).await, vec![fast], "the member endpoint");
            let at_the_end = accepted_up_to_now(&closing, &accepted).await;
            blob.close().await;
            member.close().await;

            // The member measures the list again if its home does not answer in `RELAY_KEPT_PROBE`,
            // 2 s. The home is a relay on loopback.
            assert_eq!(at_the_end, measured + 1, "1 measurement serves both");
        });
    }

    /// **A healthy rung 0 leaves the later rungs unprobed.**
    ///
    /// The walk starts rung 1 a stagger after rung 0, and a healthy rung 0 answers before that.
    /// A walk that starts every rung at once sends a probe to every relay of the list, the n0
    /// relays too, each time a member walks.
    #[test]
    fn a_healthy_rung_0_leaves_the_later_rungs_unprobed() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (first, _first_server) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, second_server) = test_relay::spawn_plain().await.expect("a local relay");

            let selected =
                select_bootstrap_rung(&[first.clone(), second], std_Duration::from_secs(2), None)
                    .await;

            assert_eq!(selected, Some(first), "the walk picks rung 0");
            assert_eq!(
                http_connections(&second_server),
                0,
                "rung 1 saw a probe, though rung 0 answered"
            );
        });
    }

    /// **A walk over silent rungs costs about one window, not one window for each rung.**
    ///
    /// A walk that probes one rung after the other waits a full window for each silent rung
    /// before it reaches a live one: 3 silent rungs cost 3 windows. The walk starts each rung a
    /// stagger after the one below it, so it waits one window plus the staggers for the silent
    /// rungs below the live one, and every member still picks the same rung.
    #[test]
    fn the_walk_of_silent_rungs_costs_about_one_window() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::allow_warn(
                "iroh::net_report::reportgen",
                "probe failed",
            );
            ::habilis_network_test_tracing::allow_warn(
                "iroh::socket::transports::relay::actor",
                "Failed to connect to relay server",
            );
            let mut list = Vec::new();
            let mut silent = Vec::new();
            for _ in 0..3 {
                let (rung, listener) = spawn_silent_rung().await;
                list.push(rung);
                silent.push(listener);
            }
            let (live, _live_server) = test_relay::spawn_plain().await.expect("a local relay");
            list.push(live.clone());
            let window = std_Duration::from_secs(2);

            let probe = |rung: RelayUrl, probes_stopped| async move {
                super::relay_rung_reachable(&rung, window, Some(probes_stopped)).await
            };

            let started = time::Instant::now();
            let stagger = std_Duration::from_millis(200);
            let selected = select_first_reachable(&list, None, stagger, probe).await;
            let took = started.elapsed();

            assert_eq!(selected, Some(live), "the walk picks the live rung");
            assert!(
                took < window * 2,
                "3 silent rungs and a live one took {took:?}, more than 2 windows of {window:?}"
            );
        });
    }

    #[test]
    fn select_bootstrap_rung_empty_list_is_none() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // Relay disabled / private ⇒ empty list ⇒ no probing, `None`
            // (joiners fall back to mDNS/DHT). The ordering/fall-through
            // logic is unit-tested via `select_first_reachable` below; the
            // down-detection primitive by `unreachable_rung_*` below.
            assert!(
                select_bootstrap_rung(&[], std_Duration::from_secs(1), None)
                    .await
                    .is_none(),
                "an empty list selects no bootstrap rung"
            );
        });
    }

    // --- liveness primitive (verify-first, CI-safe) -----------------
    //
    // The hardening's whole correctness rests on "online() within the
    // probe budget == this rung is genuinely connected". We can't kill a
    // real relay in CI (no iroh test-utils dep), but we CAN prove the
    // negative half without the network: an endpoint pinned to an
    // unreachable relay never reaches `online()`, so the timeout fires
    // and the rung is correctly judged down. (The positive/up→down
    // transition is the documented manual/local check.)

    #[test]
    fn unreachable_rung_is_detected_as_down() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // RFC-5737 TEST-NET-1, never routable ⇒ the relay handshake can
            // never connect ⇒ `select_bootstrap_rung` finds no reachable rung.
            let bogus: RelayUrl = "https://192.0.2.1./"
                .parse()
                .expect("a literal https URL parses");
            // The product gives a rung 10 s, longer than each check of the net report takes. A budget
            // that ends before them would close the endpoint before a warning of theirs can come.
            let selected = select_bootstrap_rung(&[bogus], std_Duration::from_secs(4), None).await;
            assert!(
                selected.is_none(),
                "an unreachable relay must not be selected as a live rung"
            );
        });
    }

    // --- liveness debounce (`should_evict_rung`) --------------------

    #[test]
    fn one_failed_poll_does_not_evict() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            !should_evict_rung(0),
            "one failed poll does not evict a rung"
        );
        assert!(!should_evict_rung(1), "a single blip must not re-home");
    }

    #[test]
    fn sustained_failures_evict() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            should_evict_rung(RELAY_LIVENESS_FAILS_TO_EVICT),
            "sustained failures evict a rung"
        );
        assert!(
            should_evict_rung(RELAY_LIVENESS_FAILS_TO_EVICT + 5),
            "failures beyond the eviction count still evict"
        );
    }

    /// **A return round that finds no lower rung backs off; one that finds a rung resets.**
    #[test]
    fn a_return_round_that_finds_no_rung_backs_off() {
        let _guard = ::habilis_network_test_tracing::init();
        let times = super::HomingTimes::live();
        let every = times.return_every;
        let after_a_miss = super::next_return_wait(every, false, times);
        assert_eq!(
            after_a_miss,
            every * 2,
            "a round with no answer doubles the wait"
        );
        let mut wait = every;
        for _ in 0..10 {
            wait = super::next_return_wait(wait, false, times);
        }
        assert_eq!(
            wait, times.return_backoff_max,
            "the wait saturates at the backoff cap"
        );
        assert_eq!(
            super::next_return_wait(wait, true, times),
            every,
            "a round that finds a lower rung goes back to the return interval"
        );
    }

    #[test]
    fn backoff_doubles_then_saturates_at_max() {
        let _guard = ::habilis_network_test_tracing::init();
        let max = super::RELAY_REPROBE_BACKOFF_MAX;
        let min = tuning::RELAY_REPROBE_BACKOFF_MIN;
        // Doubles each round...
        let mut backoff = min;
        let next = next_relay_backoff(backoff);
        assert_eq!(next, (min * 2).min(max), "first step doubles");
        // ...and walking it forward saturates at MAX, never beyond.
        for _ in 0..20 {
            backoff = next_relay_backoff(backoff);
        }
        assert_eq!(backoff, max, "backoff saturates at MAX");
        assert_eq!(next_relay_backoff(max), max, "stays capped at MAX");
    }

    // --- list walk (`select_first_reachable`) ---------------------
    //
    // Network-free coverage of the walk: a fake probe answers after a delay,
    // up or down, and ends early when the walk stops it. We assert which rung
    // wins, which rungs started, and which probes the walk stopped.

    fn rungs(hosts: &[&str]) -> Vec<RelayUrl> {
        hosts.iter().map(|host| rung(host)).collect()
    }

    fn short_host(url: &RelayUrl) -> String {
        let host = url.host_str().expect("the test URLs carry a host");
        host.trim_end_matches('.')
            .trim_end_matches(".example")
            .to_string()
    }

    fn host_of(rung: Option<&RelayUrl>) -> Option<String> {
        rung.map(short_host)
    }

    /// The fake answer of one rung: after `delay`, up or down.
    struct FakeRung {
        host: &'static str,
        delay: std_Duration,
        up: bool,
    }

    /// What a walk over fake rungs did. `started` is in the order the probes started, and
    /// `stopped` is sorted.
    struct Walk {
        selected: Option<String>,
        started: Vec<String>,
        stopped: Vec<String>,
    }

    /// The stagger of the fake walks: a rung that answers in 10 ms answers before the next starts.
    const FAKE_STAGGER: std_Duration = std_Duration::from_millis(100);

    /// Run the list walk over fake rungs, with `stop` as the stop of the caller. The time is
    /// paused, so the order of the probes depends on the delays of the fakes alone: a late poll of
    /// the walk on a loaded machine does not start a probe before a fast rung answers.
    async fn walk_with(
        fakes: &[FakeRung],
        stop: Option<&watch::Receiver<()>>,
        stagger: std_Duration,
    ) -> Walk {
        time::pause();
        let hosts: Vec<&str> = fakes.iter().map(|fake| fake.host).collect();
        let list = rungs(&hosts);
        let started = cell::RefCell::new(Vec::new());
        let stopped = cell::RefCell::new(Vec::new());
        let selected = select_first_reachable(&list, stop, stagger, |rung, probes_stopped| {
            let host = short_host(&rung);
            let fake = fakes
                .iter()
                .find(|fake| fake.host == host)
                .expect("each rung has a fake");
            let (delay, up) = (fake.delay, fake.up);
            started.borrow_mut().push(host.clone());
            let stopped = &stopped;
            async move {
                let answer = tokio::select! {
                    () = time::sleep(delay) => Some(up),
                    () = super::stopped(Some(probes_stopped)) => None,
                };
                if answer.is_none() {
                    stopped.borrow_mut().push(host);
                }
                answer.unwrap_or(false)
            }
        })
        .await;
        let mut stopped = stopped.into_inner();
        stopped.sort();
        Walk {
            selected: host_of(selected.as_ref()),
            started: started.into_inner(),
            stopped,
        }
    }

    async fn walk(fakes: &[FakeRung]) -> Walk {
        walk_with(fakes, None, FAKE_STAGGER).await
    }

    fn fake(host: &'static str, delay: std_Duration, up: bool) -> FakeRung {
        FakeRung { host, delay, up }
    }

    #[test]
    fn list_picks_first_when_all_reachable() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let walked = walk(&[
                fake("a", std_Duration::from_millis(400), true),
                fake("b", std_Duration::from_millis(10), true),
                fake("c", std_Duration::from_millis(10), true),
            ])
            .await;
            assert_eq!(
                walked.selected.as_deref(),
                Some("a"),
                "the first rung is picked when all are reachable, though it answers last"
            );
            assert_eq!(
                walked.started,
                vec!["a", "b", "c"],
                "a slow rung 0 lets the later rungs start, one stagger after the other"
            );
        });
    }

    #[test]
    fn list_falls_through_to_next_reachable() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // rung 0 down → rung 1 wins once rung 0 said no; the slow rung 2 is stopped.
            let walked = walk(&[
                fake("a", std_Duration::from_millis(300), false),
                fake("b", std_Duration::from_millis(10), true),
                fake("c", std_Duration::from_millis(5000), true),
            ])
            .await;
            assert_eq!(
                walked.selected.as_deref(),
                Some("b"),
                "the list falls through to the next reachable rung"
            );
            assert_eq!(
                walked.stopped,
                vec!["c"],
                "the walk stops the probe of a higher rung once it decides"
            );
        });
    }

    #[test]
    fn list_skips_multiple_dead_prefix_rungs() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let walked = walk(&[
                fake("a", std_Duration::from_millis(30), false),
                fake("b", std_Duration::from_millis(30), false),
                fake("c", std_Duration::from_millis(10), true),
            ])
            .await;
            assert_eq!(
                walked.selected.as_deref(),
                Some("c"),
                "the list skips multiple dead prefix rungs"
            );
            assert_eq!(
                walked.started,
                vec!["a", "b", "c"],
                "the walk starts each rung in order"
            );
        });
    }

    #[test]
    fn list_prefers_first_rung_when_it_recovers() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // "reset and start from the first": the walk always re-picks the
            // earliest reachable rung, so a recovered rung 0 wins over a
            // still-up rung 1.
            let walked = walk(&[
                fake("a", std_Duration::from_millis(5), true),
                fake("b", std_Duration::from_millis(5), true),
                fake("c", std_Duration::from_millis(5), true),
            ])
            .await;
            assert_eq!(
                walked.selected.as_deref(),
                Some("a"),
                "the first rung is preferred again once it recovers"
            );
            assert_eq!(
                walked.started,
                vec!["a"],
                "a rung 0 that answers within the stagger starts no later rung"
            );
        });
    }

    #[test]
    fn list_all_down_is_none() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let walked = walk(&[
                fake("a", std_Duration::from_millis(10), false),
                fake("b", std_Duration::from_millis(10), false),
                fake("c", std_Duration::from_millis(10), false),
            ])
            .await;
            assert!(
                walked.selected.is_none(),
                "every rung down ⇒ None (use mDNS/DHT)"
            );
            assert_eq!(walked.started, vec!["a", "b", "c"], "probes the whole list");
        });
    }

    #[test]
    fn list_empty_is_none_without_probing() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let walked = walk(&[]).await;
            assert!(walked.selected.is_none(), "an empty list selects nothing");
            assert!(walked.started.is_empty(), "an empty list probes nothing");
        });
    }

    /// **A rung that says no starts the next rung at once, not after the stagger.**
    #[test]
    fn a_rung_that_says_no_starts_the_next_at_once() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let started = time::Instant::now();
            let fakes = [
                fake("a", std_Duration::from_millis(10), false),
                fake("b", std_Duration::from_millis(10), true),
            ];
            let walked = walk_with(&fakes, None, std_Duration::from_secs(10)).await;
            let took = started.elapsed();
            assert_eq!(walked.selected.as_deref(), Some("b"), "rung 1 answers");
            assert!(
                took < std_Duration::from_secs(1),
                "the walk waited {took:?} for a stagger of 10 s after rung 0 said no"
            );
        });
    }

    /// **A walk that its caller stops ends every probe before it returns.**
    #[test]
    fn the_walk_stops_every_probe_when_its_caller_stops() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (stop, stopped) = watch::channel(());
            let stopping = async {
                time::sleep(std_Duration::from_millis(300)).await;
                drop(stop);
            };
            let fakes = [
                fake("a", std_Duration::from_millis(5000), true),
                fake("b", std_Duration::from_millis(5000), true),
            ];
            let (walked, ()) =
                tokio::join!(walk_with(&fakes, Some(&stopped), FAKE_STAGGER), stopping);
            assert!(walked.selected.is_none(), "a stopped walk selects nothing");
            assert_eq!(
                walked.stopped,
                vec!["a", "b"],
                "the walk stops every probe in flight"
            );
        });
    }

    /// **A walk whose caller stopped it before it began starts no probe.**
    ///
    /// The first pass of the loop queued rung 0 before it looked at the stop of the caller, and the
    /// probe, which checks only the stop of the walk, could start to bind an endpoint during a
    /// shutdown.
    #[test]
    fn a_walk_that_its_caller_stopped_before_it_began_starts_no_probe() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (stop, stopped) = watch::channel(());
            drop(stop);
            let fakes = [
                fake("a", std_Duration::from_millis(5), true),
                fake("b", std_Duration::from_millis(5), true),
            ];

            let walked = walk_with(&fakes, Some(&stopped), FAKE_STAGGER).await;

            assert!(walked.selected.is_none(), "a stopped walk selects nothing");
            assert!(
                walked.started.is_empty(),
                "the walk started the probes {:?} after its caller stopped it",
                walked.started
            );
        });
    }

    /// The script of one fake rung: what each probe of it answers, after how many milliseconds.
    /// The probe that is the n-th of the rung takes the n-th answer, or the last one when the
    /// script is shorter.
    type Script = (&'static str, &'static [(u64, bool)]);

    /// Run the list walk over scripted rungs on paused time. Returns the selected rung and the
    /// rungs of the probes, in the order that they started.
    async fn walk_scripted(
        script: &[Script],
        stagger: std_Duration,
    ) -> (Option<String>, Vec<String>) {
        time::pause();
        let hosts: Vec<&str> = script.iter().map(|(host, _)| *host).collect();
        let list = rungs(&hosts);
        let started = cell::RefCell::new(Vec::new());
        let selected = select_first_reachable(&list, None, stagger, |rung, probes_stopped| {
            let host = short_host(&rung);
            let (_, answers) = script
                .iter()
                .find(|(scripted, _)| *scripted == host)
                .expect("each rung has a script");
            let nth: usize = started
                .borrow()
                .iter()
                .filter(|seen| **seen == host)
                .count();
            let scripted = answers.get(nth).or_else(|| answers.last());
            let (delay, up) = scripted
                .copied()
                .expect("each rung scripts one answer at least");
            let delay = std_Duration::from_millis(delay);
            started.borrow_mut().push(host);
            async move {
                tokio::select! {
                    () = time::sleep(delay) => up,
                    () = super::stopped(Some(probes_stopped)) => false,
                }
            }
        })
        .await;
        (host_of(selected.as_ref()), started.into_inner())
    }

    /// **A rung that answered while a lower rung was still silent is asked again before the walk
    /// takes it.**
    ///
    /// Rung 0 is silent for 3 s. Rung 1 answers at 1.5 s, and is offline again when rung 0 says
    /// no. Rung 2 stays up. The old sequential walk first probed rung 1 after rung 0 timed out,
    /// found it dead, and fell through to rung 2.
    #[test]
    fn a_rung_that_answered_behind_a_silent_one_is_asked_again() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (selected, started) = walk_scripted(
                &[
                    ("a", &[(3000, false)]),
                    ("b", &[(1500, true), (10, false)]),
                    ("c", &[(2000, true)]),
                ],
                std_Duration::from_secs(1),
            )
            .await;
            assert_eq!(
                selected.as_deref(),
                Some("c"),
                "rung 1 went offline while rung 0 was silent: the walk falls through to rung 2"
            );
            assert_eq!(
                started,
                vec!["a", "b", "c", "b"],
                "rung 1 is asked again when rung 0 says no"
            );
        });
    }

    /// **A rung that still answers when it is asked again is the pick.**
    #[test]
    fn a_rung_that_answers_again_behind_a_silent_one_is_picked() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (selected, started) = walk_scripted(
                &[
                    ("a", &[(3000, false)]),
                    ("b", &[(1500, true), (10, true)]),
                    ("c", &[(2000, true)]),
                ],
                std_Duration::from_secs(1),
            )
            .await;
            assert_eq!(selected.as_deref(), Some("b"), "rung 1 is still up");
            assert_eq!(
                started,
                vec!["a", "b", "c", "b"],
                "rung 1 is asked once more, after rung 0 says no"
            );
        });
    }

    /// **A rung 0 that answers at once is picked on its first answer.**
    ///
    /// The fast path stays: no later rung is probed, and nothing is asked twice.
    #[test]
    fn a_rung_that_answers_first_with_nothing_below_it_is_not_asked_again() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (selected, started) = walk_scripted(
                &[("a", &[(10, true)]), ("b", &[(10, true)])],
                std_Duration::from_secs(1),
            )
            .await;
            assert_eq!(selected.as_deref(), Some("a"), "rung 0 answers");
            assert_eq!(started, vec!["a"], "one probe, and no later rung");
        });
    }

    /// **A rung that answers after every lower rung said no is picked on its first answer.**
    #[test]
    fn a_rung_that_answers_after_the_lower_ones_said_no_is_not_asked_again() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (selected, started) = walk_scripted(
                &[("a", &[(10, false)]), ("b", &[(10, true)])],
                std_Duration::from_secs(1),
            )
            .await;
            assert_eq!(selected.as_deref(), Some("b"), "rung 1 answers");
            assert_eq!(started, vec!["a", "b"], "each rung is probed once");
        });
    }

    // --- steady-state failover decision (`plan_rung_refresh`) -------
    //
    // The beacon-held / relay-enabled gate lives in the event loop (it
    // owns that state); here we cover only the pure change-detection.

    fn rung(host: &str) -> RelayUrl {
        format!("https://{host}.example./")
            .parse()
            .expect("a test host forms a valid https URL")
    }

    #[test]
    fn refresh_no_op_when_current_rung_still_first_reachable() {
        let _guard = ::habilis_network_test_tracing::init();
        let action = plan_rung_refresh(Some(rung("a")).as_ref(), Some(rung("a")));
        assert_eq!(
            action,
            RungRefresh::NoChange,
            "no change when the current rung is still the first reachable"
        );
    }

    /// A rung over plain `http://` has no TLS, and QUIC needs TLS, so it cannot serve QUIC
    /// address discovery. An endpoint that probes the default QUIC port of such a rung waits for
    /// the 3 s probe timeout of iroh before its first net report, and has no home relay until
    /// then: a peer that dials it through the relay in that time meets a relay that drops the
    /// packet.
    #[test]
    fn an_endpoint_on_a_plain_http_rung_is_online_without_the_probe_timeout() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (url, _server) = test_relay::spawn_plain()
                .await
                .expect("a plain local relay");
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(super::one_rung_mode(Some(&url)))
                .bind()
                .await
                .expect("bind an endpoint on the rung");

            let online = time::timeout(std_Duration::from_secs(2), endpoint.online())
                .await
                .is_ok();
            endpoint.close().await;

            assert!(online, "no home relay after 2 s");
        });
    }

    #[test]
    fn refresh_rehomes_when_current_rung_died() {
        // current rung a is gone; the walk now returns b → re-home to b.
        let _guard = ::habilis_network_test_tracing::init();
        let action = plan_rung_refresh(Some(rung("a")).as_ref(), Some(rung("b")));
        assert_eq!(
            action,
            RungRefresh::Rehome(Some(rung("b"))),
            "the refresh rehomes when the current rung died"
        );
    }

    #[test]
    fn refresh_rehomes_back_to_earlier_recovered_rung() {
        // we were on b (a had been down); a recovered → reset to a.
        let _guard = ::habilis_network_test_tracing::init();
        let action = plan_rung_refresh(Some(rung("b")).as_ref(), Some(rung("a")));
        assert_eq!(
            action,
            RungRefresh::Rehome(Some(rung("a"))),
            "the refresh rehomes back to the recovered earlier rung"
        );
    }

    #[test]
    fn refresh_rehomes_to_none_when_all_rungs_die() {
        // every rung unreachable → drop the relay, lean on mDNS/DHT.
        let _guard = ::habilis_network_test_tracing::init();
        let action = plan_rung_refresh(Some(rung("a")).as_ref(), None);
        assert_eq!(
            action,
            RungRefresh::Rehome(None),
            "the refresh rehomes to no rung when all rungs die"
        );
    }

    #[test]
    fn refresh_rehomes_when_relay_recovers_from_none() {
        // we had no rung (all were down); one came back → adopt it.
        let _guard = ::habilis_network_test_tracing::init();
        let action = plan_rung_refresh(None, Some(rung("a")));
        assert_eq!(
            action,
            RungRefresh::Rehome(Some(rung("a"))),
            "the refresh rehomes from none when the relay recovers"
        );
    }
}
