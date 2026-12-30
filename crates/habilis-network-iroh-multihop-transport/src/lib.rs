//! A hop-by-hop, multi-hop iroh **custom transport**.
//!
//! Registered on an iroh endpoint via the `unstable-custom-transports` seam,
//! this transport lets a peer reach a destination it cannot dial directly by
//! relaying the destination's QUIC packets through intermediate peers. iroh runs
//! its full QUIC state machine end-to-end, so the two endpoints share a real
//! [`iroh::endpoint::Connection`] (streams, congestion control, QUIC-TLS
//! end-to-end secrecy); the relays only forward opaque, already-encrypted
//! packets.
//!
//! # Shape
//!
//! - [`Topology`] is the routing brain: a metric-weighted link-state graph fed by
//!   peers' [`LinkVector`]s. Each node reads from it the next hop of a cell toward a destination.
//! - The [`CustomAddr`](iroh_base::CustomAddr) of a peer holds the application id of the peer and no way to it; the
//!   address lookup resolves a target endpoint id to one while this node has a next hop toward it. A route is
//!   never stored in iroh, so none can go stale: a link that leaves the graph costs no more cells than the time
//!   that the tables need to agree.
//! - A cell carries the destination, the source and the forwards left. Each node that holds a cell picks the next
//!   hop from its own table, minus the hops that its own gate refuses now, and never sends a cell back to the hop
//!   that it came from. A forwarder dials a hop only at the address of the vector that the hop signed, and a relay
//!   never dials an address that a cell carries.
//! - [`MultihopHandle`] owns a dedicated **underlay** iroh endpoint that carries
//!   packets hop-by-hop, and wires the transport onto an application endpoint via
//!   its [`Preset`](iroh::endpoint::presets::Preset) impl.
//!
//! # Usage
//!
//! ```no_run
//! use habilis_network_iroh_multihop_transport::{HandleConfig, LinkVector, MultihopHandle, underlay_secret};
//! use iroh::{Endpoint, SecretKey, endpoint::presets};
//!
//! # async fn demo(app_secret: SecretKey, link_vector: LinkVector) -> Result<(), Box<dyn std::error::Error>> {
//! // A dedicated underlay endpoint the crate forwards over, on the key derived
//! // from the application key.
//! let underlay: Endpoint = Endpoint::builder(presets::N0)
//!     .secret_key(underlay_secret(&app_secret))
//!     .bind()
//!     .await?;
//! let handle = MultihopHandle::new(&app_secret, underlay, HandleConfig::default())?;
//! // Wire the transport, its address lookup, and the path selector.
//! let app = Endpoint::builder(presets::N0)
//!     .secret_key(app_secret)
//!     .preset(handle.clone())
//!     .bind()
//!     .await?;
//! // Feed live link-state so routes can be computed.
//! handle.feed_topology(link_vector);
//! # let _ = app;
//! # Ok(())
//! # }
//! ```

#![cfg_attr(target_family = "wasm", deny(clippy::disallowed_methods))]

// A browser has no Tokio runtime: on wasm32, `tokio` is only the part of it that works there.
#[cfg(target_arch = "wasm32")]
extern crate habilis_network_browser_tokio as tokio;

use iroh::protocol;
use tokio::sync::mpsc;
mod admission;
mod app_id;
mod cell;
mod cell_fate;
mod destination;
mod graph;
mod handle_error;
mod hop_budget;
mod link_estimate;
mod link_metric;
mod multihop_ladder;
mod multihop_lookup;
mod multihop_transport;
mod next_hop;
mod next_hop_cache;
mod origin_state;
mod preset;
mod staleness;
#[cfg(test)]
mod test_support;
mod topology;
mod underlay;
#[cfg(test)]
mod wire_vectors;

#[cfg(kani)]
mod proofs;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use habilis_network_util::js_number::JsUint;
use iroh::address_lookup::AddressLookup;
use iroh::endpoint::transports::{CustomTransport, PathSelector};
use iroh::{Endpoint, EndpointAddr, SecretKey, Watcher as _};
use n0_future::boxed::BoxStream;
#[cfg(feature = "test-hooks")]
use n0_future::task;
use n0_future::time::{Duration, Instant};

pub use handle_error::HandleError;

/// What the data path of a node counted: a test reads them to tell where cells go.
///
/// # Examples
///
/// New counters start at zero.
///
/// ```
/// use habilis_network_iroh_multihop_transport::MultihopCounters;
///
/// let counters = MultihopCounters::default();
/// assert_eq!(counters.forwarded, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MultihopCounters {
    /// Cells passed on to a next hop for other nodes.
    pub forwarded: u64,
    /// Cells refused or dropped: a gate, a budget, a full inbox, a packet that did not fit.
    pub dropped: u64,
    /// Cells a writer dropped because its connection was not on a direct path.
    pub refused_on_relay: u64,
    /// Cells that ended here and went into the inbox of the local transport.
    pub delivered: u64,
    /// Cells dropped because the best next hop is the hop that they came from: the tables disagree.
    pub turned_back: u64,
    /// Cells dropped, or sends refused, because no neighbor of this node can reach the destination now.
    pub no_next_hop: u64,
    /// Cells dropped because they had no forward left, or claimed more forwards than the limit.
    pub hop_limit: u64,
}
pub use app_id::{AppId, UnderlayId};
pub use habilis_network_iroh_transport_util::ProtocolSet;
pub use link_estimate::{BROWSER_LINK_FLOOR, NATIVE_LINK_FLOOR, NATIVE_LINK_MAX};
pub use link_metric::LinkMetric;
pub use topology::{LinkVector, Topology, TopologyEdge, TopologyView};

use crate::destination::Destination;
use crate::hop_budget::HopBudget;
use crate::multihop_ladder::MultihopLadder;
use crate::multihop_lookup::MultihopLookup;
use crate::multihop_transport::{MultihopTransport, Shared};
use crate::next_hop::NextHop;
use crate::underlay::{ForwardAcceptor, Forwarder};
use tokio::sync::Notify;

/// Transport-type id for the multihop transport, tagging every multihop
/// [`CustomAddr`](iroh_base::CustomAddr) (see iroh's `TRANSPORTS.md` registry).
/// Declared once, in `habilis-network-iroh-transport-util`, next to the rung
/// table that reads it.
pub use habilis_network_iroh_transport_util::MULTIHOP_TRANSPORT_ID;

/// The `seq` of the next link-vector: the wall clock, kept strictly above the last one made, and never above the largest integer that a
/// JSON reader in `JavaScript` holds exactly (the wall clock reaches it in the year 287 396): there it stays.
fn next_seq(now: u64, last: u64) -> JsUint {
    JsUint::saturating(now.max(last.saturating_add(1)))
}

/// The key of the underlay endpoint that belongs to the peer holding `app`.
///
/// Derived with a fixed domain label, so the same peer always has the same
/// underlay id across restarts, and no two peers share one. The link-vector the
/// peer advertises names this id and is signed by `app`, which is what binds the
/// underlay to the peer for everyone else.
///
/// # Examples
///
/// The underlay key is derived from the application key, and it differs from it.
///
/// ```
/// use habilis_network_iroh_multihop_transport::underlay_secret;
/// use iroh_base::SecretKey;
///
/// let app = SecretKey::from_bytes(&[1u8; 32]);
/// assert_ne!(underlay_secret(&app).public(), app.public());
/// ```
#[must_use]
pub fn underlay_secret(app: &SecretKey) -> SecretKey {
    SecretKey::from_bytes(&blake3::derive_key(UNDERLAY_KEY_DOMAIN, &app.to_bytes()))
}

const UNDERLAY_KEY_DOMAIN: &str = "habilis-network-iroh-multihop-transport underlay key v1";

/// Terminal-delivery queue depth into the local transport's `poll_recv`.
const INBOUND_CAP: usize = 256;

/// When [`MultihopHandle::link_costs`] measures the links again.
///
/// # Examples
///
/// ```
/// use habilis_network_iroh_multihop_transport::CostRefresh;
///
/// assert_ne!(CostRefresh::Measure, CostRefresh::Keep);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CostRefresh {
    /// Measure each link again, and move its advertised cost when the measure left the band of
    /// the cost that went out: the link-state tick.
    Measure,
    /// Keep the cost that went out for each link, and measure only a link that has none yet: a
    /// vector between two ticks, which a change of the links sends, so that a measure that moves
    /// does not send a broadcast of its own.
    Keep,
}

/// How a [`MultihopHandle`] behaves. The mesh policy and the caller decide it;
/// an endpoint that is injected into a mesh must be built with the values that
/// mesh's policy implies (see `InjectedEndpoint::bind` in the engine).
///
/// # Examples
///
/// By default the relay does not carry payload.
///
/// ```
/// use habilis_network_iroh_multihop_transport::HandleConfig;
///
/// let config = HandleConfig::default();
/// assert!(!config.relay_payload);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct HandleConfig {
    /// Whether the relay may carry cells (the mesh's `relay_transport`). Off, the
    /// relay is for lookup alone: the forwarder drops a cell it would send, and
    /// one it receives, unless the connection's selected path is not the relay.
    pub relay_payload: bool,
    /// How long a link-vector stays without a newer one, how old a vector may be
    /// when it arrives, and how long a removed peer is remembered. See
    /// [`Topology::with_max_age`] for the trade.
    pub vector_max_age: Duration,
    /// How long the gate may go without a direct path to a hop (the hop waits, and its cells wait in the
    /// queue of its writer) before the hop is stuck: no candidate for a next hop, and not advertised as a link.
    /// A hop is stuck on the first look after the deadline, so at most one tick of the writer (1 s) later.
    pub relay_stuck_after: Duration,
    /// The floor of the cost that this node advertises for each link that leaves it: the
    /// measured part of the link is added to it (see [`MultihopHandle::link_costs`]). The routing
    /// graph is directed: the links that leave a node carry the cost that the node advertises,
    /// and the links that enter it carry the cost of its neighbors. A node with a high floor is
    /// therefore paid for once as a hop in the middle of a route, and not as a destination.
    /// It must stay finite: the graph drops a link of infinite cost. See
    /// [`for_browser`](Self::for_browser).
    pub link_cost: u32,
}

impl Default for HandleConfig {
    fn default() -> Self {
        Self {
            relay_payload: false,
            vector_max_age: topology::DEFAULT_VECTOR_MAX_AGE,
            relay_stuck_after: Duration::from_secs(20),
            link_cost: NATIVE_LINK_FLOOR,
        }
    }
}

impl HandleConfig {
    /// Set whether the relay carries payload.
    #[must_use]
    pub fn relay_payload(
        mut self,
        // true lets the relay carry payload
        relay_payload: bool,
    ) -> Self {
        self.relay_payload = relay_payload;
        self
    }

    /// Set the age after which a vector entry is dropped.
    #[must_use]
    pub fn vector_max_age(mut self, vector_max_age: Duration) -> Self {
        self.vector_max_age = vector_max_age;
        self
    }

    /// Set how long a hop may stay stuck on the relay before it is reported.
    #[must_use]
    pub fn relay_stuck_after(mut self, relay_stuck_after: Duration) -> Self {
        self.relay_stuck_after = relay_stuck_after;
        self
    }

    /// Replaces the floor of the cost advertised for each link, instead of
    /// [`NATIVE_LINK_FLOOR`].
    #[must_use]
    pub fn link_cost(mut self, link_cost: u32) -> Self {
        self.link_cost = link_cost;
        self
    }

    /// The config of a browser: the default, with [`BROWSER_LINK_FLOOR`] added to the floor of
    /// each link, so that routes avoid a browser as a hop and use it only when nothing else
    /// reaches the destination: one browser hop costs more than the longest native route, each of
    /// whose links is capped at [`NATIVE_LINK_MAX`]. The cost is self-asserted, like every
    /// advertised metric.
    #[must_use]
    pub fn for_browser() -> Self {
        Self {
            link_cost: BROWSER_LINK_FLOOR + NATIVE_LINK_FLOOR,
            ..Self::default()
        }
    }
}

/// A handle to a live multihop transport: its underlay endpoint, forwarder, and
/// routing table. Clone-cheap (`Arc` inside). Register it on an application
/// endpoint with [`Endpoint::builder(..).preset(handle)`](iroh::endpoint::presets::Preset),
/// then keep it to [`feed_topology`](Self::feed_topology) as link-state changes.
///
/// The key passed to [`new`](Self::new) **must** be the secret key of the
/// application endpoint this handle is presetted onto: its public key is stamped
/// as our hop identity in every cell we originate, and it signs the link-vectors
/// we advertise. The handle therefore **holds that key**, and so does every clone
/// of it. Its `Debug` output shows no key material.
///
/// # Examples
///
/// A handle runs on a live endpoint, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_multihop_transport::MultihopHandle;
///
/// # fn demo(handle: MultihopHandle) {
/// drop(handle);
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct MultihopHandle {
    // every clone of the handle shares one inner state
    inner: Arc<HandleInner>,
}

#[derive(Debug)]
struct HandleInner {
    secret: SecretKey,
    config: HandleConfig,
    /// The `seq` of the last vector this handle made.
    last_seq: AtomicU64,
    // shared with the accept loop that forwards for the handle
    forwarder: Arc<Forwarder>,
    // shared with the forwarder and the lookup, which read the vectors
    topology: Arc<RwLock<Topology>>,
    self_id: AppId,
    underlay: Endpoint,
    // the endpoint and the handle share the one transport
    transport: Arc<MultihopTransport>,
    // Kept alive so the underlay's `FORWARD_ALPN` accept loop keeps running;
    // `close` shuts it down.
    router: protocol::Router,
    /// The cost that went out in the last vector for each link, which a measure must leave the
    /// band of before it moves (see [`CostRefresh`]).
    advertised: Mutex<HashMap<AppId, u32>>,
}

impl MultihopHandle {
    /// Build a handle over `underlay`, an endpoint dedicated to hop-by-hop
    /// forwarding. Must be called from within a tokio runtime (it spawns the
    /// forwarder's accept loop). `secret` is the application endpoint's key.
    ///
    /// `config` sets the relay rule, the age of a link-vector and how long a hop
    /// may sit on the relay: see [`HandleConfig`].
    ///
    /// # Errors
    /// # Errors
    /// A [`HandleError`] when the forwarder ALPN or the underlay key is not valid.
    pub fn new(
        secret: &SecretKey,
        underlay: Endpoint,
        config: HandleConfig,
    ) -> Result<Self, HandleError> {
        Self::with_protocols(secret, underlay, config, ProtocolSet::default())
    }

    /// [`new`](Self::new), and the underlay also accepts `protocols`, each an ALPN
    /// and its handler. The underlay has one router, so a protocol of the
    /// embedder (the `WebRTC` signal, which opens a session on the underlay) can
    /// only be registered here.
    ///
    /// # Errors
    /// # Errors
    /// A [`HandleError`] when the forwarder ALPN or the underlay key is not valid.
    pub fn with_protocols(
        secret: &SecretKey,
        underlay: Endpoint,
        config: HandleConfig,
        protocols: ProtocolSet,
    ) -> Result<Self, HandleError> {
        let protocols: Vec<_> = protocols.into_iter().collect();
        if protocols
            .iter()
            .any(|(alpn, _)| alpn.as_slice() == underlay::FORWARD_ALPN)
        {
            return Err(HandleError::ForwarderAlpn);
        }
        let app_id = AppId::new(secret.public());
        if underlay.id() != underlay_secret(secret).public() {
            return Err(HandleError::UnderlayKey);
        }
        let (inbound_tx, inbound_rx) = mpsc::channel(INBOUND_CAP);
        // shared with the forwarder and the lookup, which read the vectors
        let topology = Arc::new(RwLock::new(Topology::with_max_age(config.vector_max_age)));
        // shared with the handle accept loop that forwards for it
        let forwarder = Arc::new(Forwarder::new(
            underlay.clone(),
            app_id,
            inbound_tx,
            config.relay_payload,
            config.relay_stuck_after,
            Arc::clone(&topology),
        ));

        let self_addr = Destination::new(app_id).encode();
        // shared by the transport and its receive task
        let shared = Arc::new(Shared {
            self_addr,
            forwarder: Arc::clone(&forwarder),
        });

        // the endpoint and the handle share the one transport
        let transport = Arc::new(MultihopTransport::new(shared, inbound_rx));
        let mut router = protocol::Router::builder(underlay.clone()).accept(
            underlay::FORWARD_ALPN,
            ForwardAcceptor::new(Arc::clone(&forwarder)),
        );
        for (alpn, handler) in protocols {
            router = router.accept(alpn, handler);
        }
        let router = router.spawn();

        Ok(Self {
            // every clone of the handle shares this inner state
            inner: Arc::new(HandleInner {
                secret: secret.clone(),
                config,
                last_seq: AtomicU64::new(0),
                forwarder: Arc::clone(&forwarder),
                topology,
                self_id: app_id,
                underlay,
                transport,
                router,
                advertised: Mutex::new(HashMap::new()),
            }),
        })
    }

    /// Ingest a peer's link-vector into the routing table. Returns whether the
    /// table changed (i.e. the vector was newer than what we held).
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn feed_topology(&self, vector: LinkVector) -> bool {
        self.inner
            .topology
            .write()
            .expect("topology lock poisoned")
            .ingest(vector)
    }

    /// The custom address of `dst`, if this node has a next hop toward it now: what the address lookup would
    /// answer. The address names the destination and no way to it, so it never goes stale; each node that holds a
    /// cell picks the next hop from its own table. A dial can carry it, to teach iroh the address when iroh runs
    /// no lookup, which it does not while a non-relay path is selected.
    ///
    /// A neighbor that the gate of this node refuses now is no next hop, so while every neighbor on a way is
    /// refused this is `None`. The address lookup answers the same way.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn route_addr(&self, dst: AppId) -> Option<iroh_base::CustomAddr> {
        self.next_hop_of(dst)
            .map(|_| Destination::new(dst).encode())
    }

    /// The neighbor that this node picks now as the next hop of a cell for `dst`, or `None` when no neighbor
    /// can carry it.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn next_hop_of(&self, dst: AppId) -> Option<AppId> {
        match self.inner.forwarder.next_hop(dst, None, HopBudget::ORIGIN) {
            NextHop::Forward(neighbor) => Some(neighbor),
            NextHop::TurnedBack | NextHop::Unreachable => None,
        }
    }

    /// Whether the table of this node has a way to `dst`: a neighbor of this node that has a path to `dst` in the
    /// vectors that it holds. It reads the table only. The gate is not read: a hop is refused for a moment at the
    /// start of each writer, and a pinned connection must live through that moment.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn has_route_in_table(&self, dst: AppId) -> bool {
        let topology = self.inner.topology.read().expect("topology lock poisoned");
        let next = topology.next_hop(
            self.inner.self_id,
            dst,
            &HashSet::new(),
            &HashSet::new(),
            HopBudget::ORIGIN,
        );
        matches!(next, NextHop::Forward(_))
    }

    /// Put the hop `hop` (an application id) in wait now, as if the gate did not admit it and the deadline had
    /// not passed: for a test of a holder that takes another hop first. A hop whose underlay is unknown is left
    /// alone.
    #[cfg(feature = "test-hooks")]
    pub fn hold_hop_for_test(&self, hop: AppId) {
        if let Some(underlay) = self.underlay_addr_of(hop) {
            self.inner
                .forwarder
                .hold_hop_for_test(UnderlayId::new(underlay.id), hop);
        }
    }

    /// Make the hop `hop` (an application id) stuck now, without the deadline having passed: it is no
    /// candidate for a next hop. A hop whose underlay is unknown is left alone.
    #[cfg(feature = "test-hooks")]
    pub fn stick_hop_for_test(&self, hop: AppId) {
        if let Some(underlay) = self.underlay_addr_of(hop) {
            self.inner
                .forwarder
                .stick_hop_for_test(UnderlayId::new(underlay.id), hop);
        }
    }

    /// Make the underlay select its path to the hop `hop` (an application id) again. iroh selects a path only on
    /// a path event, and a cut of the test hooks is none; a connect that completes is one. A hop whose underlay
    /// is unknown is left alone. A connect that fails is no event, and the hooks drop no packet, so no timeout
    /// comes in its place: the old path stays selected.
    #[cfg(feature = "test-hooks")]
    pub fn nudge_hop_for_test(&self, hop: AppId) {
        if let Some(address) = self.underlay_addr_of(hop) {
            let underlay = self.inner.underlay.clone();
            task::spawn(async move {
                if let Ok(connection) = underlay.connect(address, underlay::FORWARD_ALPN).await {
                    connection.close(0u32.into(), b"nudge");
                }
            });
        }
    }

    /// Send one cell for `dst` from this node, as a packet of QUIC does: for a test of the counters that a drop
    /// moves. `true` when a next hop took the cell.
    #[cfg(feature = "test-hooks")]
    #[must_use]
    pub fn originate_for_test(&self, dst: AppId, packet: Vec<u8>) -> bool {
        self.inner.forwarder.originate(dst, packet).is_ok()
    }

    /// The open paths of the connection that this node's writer holds toward the
    /// underlay `underlay_id`, now, each with whether it is the selected one: the
    /// reading that the relay gate takes before it admits a cell. `None` when no
    /// writer for that hop is live.
    #[cfg(feature = "test-hooks")]
    #[must_use]
    pub fn underlay_paths_for_test(
        &self,
        underlay_id: UnderlayId,
    ) -> Option<impl Iterator<Item = (iroh::TransportAddr, bool)>> {
        self.inner
            .forwarder
            .writer_paths(underlay_id)
            .map(Vec::into_iter)
    }

    /// Woken when the relay rule starts to refuse a hop, when a refused hop becomes
    /// stuck, and when it admits one that it refused: the moments at which the best
    /// route to a peer, or the links of [`link_vector`](Self::link_vector), can change,
    /// well before the next link-state tick. A holder that dials by
    /// [`route_addr`](Self::route_addr) can choose again then, and a holder that
    /// advertises links can send its vector again.
    #[must_use]
    // the caller awaits the same Notify the topology signals
    pub fn route_wake(&self) -> Arc<Notify> {
        self.inner.forwarder.route_wake()
    }

    /// Drop an origin's advertised links (e.g. a peer that left the mesh).
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn remove_origin(&self, origin: AppId) -> bool {
        self.inner.forwarder.forget_estimate(origin);
        self.inner
            .advertised
            .lock()
            .expect("advertised mutex poisoned")
            .remove(&origin);
        self.inner
            .topology
            .write()
            .expect("topology lock poisoned")
            .remove(origin)
    }

    /// The application endpoint id this handle stamps as the hop identity of
    /// every cell it originates.
    #[must_use]
    pub fn app_id(&self) -> AppId {
        self.inner.self_id
    }

    /// The floor of the cost that this handle advertises for each link that leaves it
    /// ([`HandleConfig::link_cost`]).
    #[must_use]
    pub fn link_cost(&self) -> u32 {
        self.inner.config.link_cost
    }

    /// The cost to advertise for the link to each of `neighbors`: the floor of this handle plus
    /// what its writer measured on the link (the round trip of the selected direct path, raised by
    /// its loss), or a fixed unknown part for a link with no recent reading. A reading is recent
    /// for twice the age of a vector, so a link that went quiet keeps its cost for that long.
    ///
    /// With [`CostRefresh::Measure`] a cost moves only when the measure left the band of the cost
    /// that went out. With [`CostRefresh::Keep`] each link keeps the cost that went out. Nothing is
    /// recorded here: the costs that went out are the ones of the last [`link_vector`](Self::link_vector),
    /// so a vector that the pace holds back leaves them as they were.
    ///
    /// # Panics
    /// If the lock of the advertised costs is poisoned by a panic in another thread.
    pub fn link_costs(
        &self,
        neighbors: impl IntoIterator<Item = AppId>,
        refresh: CostRefresh,
    ) -> impl Iterator<Item = (AppId, u32)> {
        let floor = self.inner.config.link_cost;
        let max_age = self.inner.config.vector_max_age.saturating_mul(2);
        let advertised = self
            .inner
            .advertised
            .lock()
            .expect("advertised mutex poisoned");
        let mut costs = Vec::new();
        for neighbor in neighbors {
            let went_out = advertised.get(&neighbor).copied();
            let cost = if let (CostRefresh::Keep, Some(cost)) = (refresh, went_out) {
                cost
            } else {
                let measured = self.inner.forwarder.measured_part(neighbor, max_age);
                link_estimate::held_cost(floor, went_out, link_estimate::link_cost(floor, measured))
            };
            costs.push((neighbor, cost));
        }
        if refresh == CostRefresh::Measure {
            self.inner.forwarder.prune_estimates(max_age);
        }
        costs.into_iter()
    }

    /// Whether this handle lets the relay carry cells. A mesh whose policy has no
    /// `relay` must not be given a handle that does.
    #[must_use]
    pub fn relay_payload(&self) -> bool {
        self.inner.config.relay_payload
    }

    /// The application ids of the hops whose underlay has stayed on the relay,
    /// refused by the gate, for longer than the configured deadline. They are not
    /// advertised as links.
    pub fn stuck_hops(&self) -> impl Iterator<Item = AppId> {
        self.inner.forwarder.stuck_hops().into_iter()
    }

    /// Close the underlay: stop its accept loop and close its endpoint, so iroh
    /// does not log an ERROR for an endpoint dropped without a close. Safe to call
    /// again and from any clone of the handle: a second call returns at once.
    /// Close only a handle that the caller owns; every clone shares this underlay.
    pub async fn close(&self) {
        if let Err(error) = self.inner.router.shutdown().await {
            tracing::debug!(%error, "the underlay router failed while it shut down");
        }
    }

    /// The router of the underlay, for a caller that bounds its shutdown itself: [`close`](Self::close)
    /// waits for it with no bound.
    #[must_use]
    pub fn router(&self) -> &protocol::Router {
        &self.inner.router
    }

    /// Whether [`close`](Self::close) has closed the underlay endpoint.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.underlay.is_closed()
    }

    /// The id of this node's underlay endpoint: the key derived by
    /// [`underlay_secret`], not the application endpoint's.
    #[must_use]
    pub fn underlay_id(&self) -> UnderlayId {
        UnderlayId::new(self.inner.underlay.id())
    }

    /// The ports this node's underlay endpoint is bound on, for a test that
    /// blocks IP between underlays. Not in a browser, which binds no socket.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn underlay_ports(&self) -> impl Iterator<Item = u16> {
        self.inner
            .underlay
            .bound_sockets()
            .into_iter()
            .map(|socket| socket.port())
    }

    /// The underlay address that `origin` advertised in its newest link-vector,
    /// for dialing its underlay directly. `None` if we hold no vector from it.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn underlay_addr_of(&self, origin: AppId) -> Option<EndpointAddr> {
        self.inner
            .topology
            .read()
            .expect("topology lock poisoned")
            .underlay_of(origin)
    }

    /// How many cells this node passed on for other nodes. Cells it sends for
    /// itself, and cells that end here, are not counted.
    #[must_use]
    pub fn forwarded_cells(&self) -> u64 {
        self.inner.forwarder.forwarded_cells()
    }

    /// The counters of the data path of this node.
    #[must_use]
    pub fn counters(&self) -> MultihopCounters {
        self.inner.forwarder.counters()
    }

    /// The application id of the peer whose multihop underlay endpoint is
    /// `underlay_id`, from the link-vectors we hold. `None` if no vector names it.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn app_id_of(&self, underlay_id: UnderlayId) -> Option<AppId> {
        self.inner
            .topology
            .read()
            .expect("topology lock poisoned")
            .app_id_of(underlay_id)
    }

    /// This node's current underlay dial address, for advertising to peers so
    /// they can route through us.
    #[must_use]
    pub fn underlay_addr(&self) -> EndpointAddr {
        self.inner.underlay.addr()
    }

    /// The underlay dial address each time it changes, as when its relay comes up: the peers
    /// hold the address of the last vector.
    pub fn underlay_addr_changes(&self) -> BoxStream<EndpointAddr> {
        Box::pin(self.inner.underlay.watch_addr().stream_updates_only())
    }

    /// Build this node's own link-vector for gossiping: our underlay address plus
    /// one `(neighbour, cost)` link per direct neighbour, less the hops whose
    /// underlay is stuck on the relay (a link that carries nothing is not a link).
    ///
    /// Its `seq` is the wall-clock time in milliseconds, kept strictly above the
    /// last one this handle made, so a restart with the same key never loses to
    /// the vectors it sent before. Its links are the costs that went out, which
    /// [`link_costs`](Self::link_costs) holds to.
    ///
    /// # Panics
    /// If the lock of the advertised costs is poisoned by a panic in another thread.
    #[must_use]
    pub fn link_vector(&self, mut links: Vec<(AppId, u32)>) -> LinkVector {
        let stuck: Vec<_> = self.stuck_hops().collect();
        links.retain(|(neighbour, _)| !stuck.contains(neighbour));
        let went_out: HashMap<AppId, u32> = links.iter().copied().collect();
        // Held through the allocation of `seq`: two clones that make vectors at once record their
        // costs in the order of their `seq`, so the costs kept are those of the newest vector.
        let mut advertised = self
            .inner
            .advertised
            .lock()
            .expect("advertised mutex poisoned");
        *advertised = went_out;
        let now = topology::wall_clock_ms();
        // `update` gives the value it replaced, so the new one is the same step again.
        let previous = self
            .inner
            .last_seq
            .update(Ordering::SeqCst, Ordering::SeqCst, |last| {
                next_seq(now, last).get()
            });
        let seq = next_seq(now, previous);
        drop(advertised);
        LinkVector::signed(&self.inner.secret, seq, self.underlay_addr(), links)
    }

    /// Drop every vector whose newest version arrived more than the configured
    /// max age ago, so a crashed peer leaves no edge in the routing graph. Returns
    /// how many.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn expire_stale(&self) -> usize {
        // The estimates of links that went quiet go too, for a caller that never measures.
        let max_age = self.inner.config.vector_max_age.saturating_mul(2);
        self.inner.forwarder.prune_estimates(max_age);
        self.inner
            .topology
            .write()
            .expect("topology lock poisoned")
            .expire_older_than(Instant::now(), topology::wall_clock_ms())
    }

    /// A JSON-serializable snapshot of the routing graph from this node's point of
    /// view, for the `topology` IPC query.
    ///
    /// # Panics
    /// If the routing-table lock is poisoned by a panic in another thread.
    #[must_use]
    pub fn topology_view(&self) -> TopologyView {
        self.inner
            .topology
            .read()
            .expect("topology lock poisoned")
            .view(self.inner.self_id)
    }

    /// The custom transport factory, for `Builder::add_custom_transport`.
    #[must_use]
    // trait object: the endpoint builder takes the transport by Arc
    pub fn custom_transport(&self) -> Arc<dyn CustomTransport> {
        // the endpoint and the handle share the one transport
        Arc::clone(&self.inner.transport) as Arc<dyn CustomTransport>
    }

    /// The address lookup that resolves a target endpoint id to a routed multihop
    /// address, for `Builder::address_lookup`.
    #[must_use]
    pub fn address_lookup(&self) -> impl AddressLookup + use<> {
        MultihopLookup::new(self.inner.self_id, Arc::clone(&self.inner.forwarder))
    }

    /// The path selector: a direct path, then multihop, then the relay. For
    /// `Builder::path_selector`.
    #[must_use]
    // trait object: the endpoint builder takes the selector by Arc
    pub fn path_selector(&self) -> Arc<dyn PathSelector> {
        // trait object: the endpoint builder takes the selector by Arc
        Arc::new(MultihopLadder::new(self.inner.self_id.get()))
    }
}

/// The path selector of an underlay endpoint, whose id is `underlay_id`: the same
/// ladder as [`MultihopHandle::path_selector`]. The underlay has an endpoint of
/// its own, with a key of its own, so a test that takes its IP paths away
/// (`habilis-network-iroh-transport-util`'s tables) needs a selector that reads
/// them. The handle does not exist yet when the underlay is built, hence a free
/// function. For `Builder::path_selector`.
///
/// # Examples
///
/// It builds a path selector for one underlay endpoint.
///
/// ```
/// use habilis_network_iroh_multihop_transport::{UnderlayId, underlay_path_selector};
/// use iroh_base::SecretKey;
///
/// let id = SecretKey::from_bytes(&[1u8; 32]).public();
/// let _selector = underlay_path_selector(UnderlayId::new(id));
/// ```
#[must_use]
// trait object: the endpoint builder takes the selector by Arc
pub fn underlay_path_selector(underlay_id: UnderlayId) -> Arc<dyn PathSelector> {
    // trait object: the endpoint builder takes the selector by Arc
    Arc::new(MultihopLadder::new(underlay_id.get()))
}

#[cfg(test)]
mod tests {
    use habilis_network_util::js_number::JsUint;

    use std::time::Duration;

    use iroh::endpoint::presets;
    use iroh::{Endpoint, RelayMode, SecretKey};

    use super::{
        AppId, BROWSER_LINK_FLOOR, CostRefresh, HandleConfig, MultihopHandle, NATIVE_LINK_FLOOR,
        ProtocolSet, UnderlayId, underlay_secret,
    };
    use crate::cell::Cell;
    use crate::destination::Destination;
    use crate::hop_budget::HopBudget;
    use crate::link_estimate::UNKNOWN_PART;
    use crate::next_hop::NextHop;
    use crate::test_support;

    use crate::{cell, link_metric, topology, underlay};
    use iroh::{endpoint, protocol};
    use std::net;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc as std_Arc, atomic};
    use std::time::Instant as std_Instant;
    use tokio::time;
    #[test]
    fn the_underlay_key_is_derived_from_the_peer_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = SecretKey::from_bytes(&[7; 32]);
        let other = SecretKey::from_bytes(&[8; 32]);
        assert_eq!(
            underlay_secret(&peer).public(),
            underlay_secret(&peer).public(),
            "stable across restarts"
        );
        assert_ne!(
            underlay_secret(&peer).public(),
            peer.public(),
            "not the application id: a relay would deliver to only one of them"
        );
        assert_ne!(
            underlay_secret(&peer).public(),
            underlay_secret(&other).public(),
            "one underlay per peer"
        );
    }

    /// RFC 4648 base32 without padding, upper case: one of the two encodings that
    /// iroh uses for keys.
    fn base32(bytes: &[u8]) -> String {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
        let mut out = String::new();
        let (mut acc, mut bits) = (0_u32, 0_u32);
        for byte in bytes {
            acc = (acc << 8) | u32::from(*byte);
            bits += 8;
            while bits >= 5 {
                let index = usize::try_from((acc >> (bits - 5)) & 31).expect("five bits");
                out.push(char::from(ALPHABET[index]));
                bits -= 5;
            }
            acc &= (1 << bits) - 1;
        }
        if bits > 0 {
            let index = usize::try_from((acc << (5 - bits)) & 31).expect("five bits");
            out.push(char::from(ALPHABET[index]));
        }
        out
    }

    /// Bitcoin-alphabet base58 of a key with no leading zero byte.
    fn base58(bytes: &[u8]) -> String {
        const ALPHABET: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
        let mut digits: Vec<u8> = Vec::new();
        for byte in bytes {
            let mut carry = u32::from(*byte);
            for digit in &mut digits {
                carry += u32::from(*digit) << 8;
                *digit = u8::try_from(carry % 58).expect("below 58");
                carry /= 58;
            }
            while carry > 0 {
                digits.push(u8::try_from(carry % 58).expect("below 58"));
                carry /= 58;
            }
        }
        digits
            .iter()
            .rev()
            .map(|digit| char::from(ALPHABET[usize::from(*digit)]))
            .collect()
    }

    /// The encoders below stand in for iroh's key encodings in the Debug test; a
    /// wrong one would make that test pass for nothing.
    #[test]
    fn the_test_encoders_match_known_vectors() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(base32(b"foobar"), "MZXW6YTBOI", "RFC 4648 vector");
        assert_eq!(
            base58(b"hello world"),
            "StV1DL6CwTryKyV",
            "the usual base58 vector"
        );
    }

    #[test]
    fn the_debug_output_of_a_handle_shows_no_key_material() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // Distinct bytes, so no pattern of one repeated byte stands for the key.
            let mut bytes = [0_u8; 32];
            for (index, byte) in bytes.iter_mut().enumerate() {
                *byte = u8::try_from(index)
                    .expect("below 32")
                    .wrapping_mul(7)
                    .wrapping_add(3);
            }
            let secret = SecretKey::from_bytes(&bytes);
            let underlay: Endpoint = Endpoint::builder(presets::Minimal)
                .secret_key(underlay_secret(&secret))
                .relay_mode(RelayMode::Disabled)
                .bind()
                .await
                .expect("bind an underlay");
            close_at_end(&underlay);
            let handle = MultihopHandle::new(&secret, underlay, HandleConfig::default())
                .expect("underlay on the derived key");
            let shown = format!("{handle:?}");

            let lower_hex = hex(&bytes);
            let forms = [
                ("hex", lower_hex.clone()),
                ("hex upper", lower_hex.to_uppercase()),
                ("base32", base32(&bytes)),
                ("base32 lower", base32(&bytes).to_lowercase()),
                ("base58", base58(&bytes)),
                ("byte list", format!("{bytes:?}")),
            ];
            for (name, form) in forms {
                assert!(!shown.contains(&form), "the key as {name}: {shown}");
            }
            assert!(
                !shown.as_bytes().windows(32).any(|run| run == bytes),
                "the 32 raw bytes of the key: {shown}"
            );
        });
    }

    fn hex(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        bytes.iter().fold(String::new(), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
    }

    /// Closes the endpoint at the end of the test, so that it does not drop open.
    fn close_at_end(endpoint: &Endpoint) {
        let endpoint = endpoint.clone();
        habilis_network_test_tracing::at_end(async move { endpoint.close().await });
    }

    /// An underlay on loopback only, bound to the derived key of `secret`.
    async fn loopback_underlay(secret: &SecretKey) -> Endpoint {
        let loopback_addr: net::SocketAddr = "127.0.0.1:0".parse().expect("loopback");
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(secret))
            .relay_mode(RelayMode::Disabled);
        let bound = builder.bind_addr(loopback_addr).expect("valid bind addr");
        let underlay: Endpoint = bound.bind().await.expect("bind a loopback underlay");
        close_at_end(&underlay);
        underlay
    }

    /// Counts the connections it accepts, then waits for the dialer to close.
    #[derive(Debug, Clone)]
    // the test reads the count the handler increments
    struct Counting(std_Arc<atomic::AtomicUsize>);

    impl protocol::ProtocolHandler for Counting {
        async fn accept(
            &self,
            connection: endpoint::Connection,
        ) -> Result<(), protocol::AcceptError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            connection.closed().await;
            Ok(())
        }
    }

    const EXTRA_ALPN: &[u8] = b"test/extra/1";

    #[test]
    fn an_extra_protocol_is_accepted_on_the_underlay() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // the test reads the count after the accept loop runs
            let accepted = std_Arc::new(atomic::AtomicUsize::new(0));
            let secret = SecretKey::from_bytes(&[51; 32]);
            let handle = MultihopHandle::with_protocols(
                &secret,
                loopback_underlay(&secret).await,
                HandleConfig::default(),
                ProtocolSet::default()
                    .protocol(EXTRA_ALPN.to_vec(), Counting(std_Arc::clone(&accepted))),
            )
            .expect("an extra ALPN is allowed");

            let loopback_addr: net::SocketAddr = "127.0.0.1:0".parse().expect("loopback");
            let builder = Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled);
            let bound = builder.bind_addr(loopback_addr).expect("valid bind addr");
            let client: Endpoint = bound.bind().await.expect("bind a client");
            close_at_end(&client);
            let connection = client
                .connect(handle.underlay_addr(), EXTRA_ALPN)
                .await
                .expect("the underlay answers the extra ALPN");
            connection.close(0u32.into(), b"done");
            time::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                accepted.load(Ordering::SeqCst),
                1,
                "one extra protocol is accepted on the underlay"
            );
        });
    }

    #[test]
    fn the_forward_alpn_cannot_be_given_to_another_handler() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let secret = SecretKey::from_bytes(&[52; 32]);
            let result = MultihopHandle::with_protocols(
                &secret,
                loopback_underlay(&secret).await,
                HandleConfig::default(),
                ProtocolSet::default().protocol(
                    underlay::FORWARD_ALPN.to_vec(),
                    Counting(std_Arc::default()),
                ),
            );
            assert!(result.is_err(), "the forwarder keeps its own ALPN");
        });
    }

    #[test]
    fn the_underlay_address_of_an_origin_comes_from_its_link_vector() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (me, other) = (
                SecretKey::from_bytes(&[53; 32]),
                SecretKey::from_bytes(&[54; 32]),
            );
            let handle =
                MultihopHandle::new(&me, loopback_underlay(&me).await, HandleConfig::default())
                    .expect("underlay on the derived key");
            assert_eq!(
                handle.underlay_addr_of(AppId::new(other.public())),
                None,
                "no vector yet"
            );

            let their_underlay = iroh::EndpointAddr::new(underlay_secret(&other).public());
            let vector = crate::LinkVector::signed(
                &other,
                JsUint::saturating(topology::wall_clock_ms()),
                their_underlay.clone(),
                Vec::new(),
            );
            assert!(
                handle.feed_topology(vector),
                "the vector feeds the topology"
            );
            assert_eq!(
                handle.underlay_addr_of(AppId::new(other.public())),
                Some(their_underlay),
                "the underlay address of an origin comes from its link vector"
            );
            assert_eq!(
                handle.underlay_addr_of(AppId::new(me.public())),
                None,
                "not our own"
            );
        });
    }

    /// A handle whose underlay can only reach other underlays through the relay.
    async fn relay_only_handle(secret: &SecretKey, url: &iroh::RelayUrl) -> MultihopHandle {
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(secret))
            .relay_mode(RelayMode::custom([url.clone()]));
        let underlay: Endpoint = builder
            .clear_ip_transports()
            .bind()
            .await
            .expect("bind a relay-only underlay");
        close_at_end(&underlay);
        time::timeout(Duration::from_secs(10), underlay.online())
            .await
            .expect("the underlay reaches the relay");
        let config = HandleConfig {
            relay_stuck_after: Duration::from_millis(300),
            ..HandleConfig::default()
        };
        MultihopHandle::new(secret, underlay, config).expect("underlay on the derived key")
    }

    /// Feed the topology of `handle` with a mesh whose members all name each other: `nodes` are the other members
    /// with the links that they name, and `own` the links of the handle. A link is an edge only when both ends
    /// name it, so every link that one end names and the other does not gets its other end at the same cost.
    fn feed_mutual_mesh(
        handle: &MultihopHandle,
        me: &SecretKey,
        nodes: &[(&SecretKey, Vec<(AppId, u32)>)],
        own: Vec<(AppId, u32)>,
    ) {
        let me_id = AppId::new(me.public());
        let mut members: Vec<(AppId, Vec<(AppId, u32)>)> = Vec::new();
        for (node, links) in nodes {
            members.push((AppId::new(node.public()), links.clone()));
        }
        members.push((me_id, own));
        let mut claims: Vec<(AppId, AppId, u32)> = Vec::new();
        for (from, out) in &members {
            for (to, cost) in out {
                claims.push((*from, *to, *cost));
            }
        }
        for (from, to, cost) in claims {
            if let Some((_, out)) = members.iter_mut().find(|(origin, _)| *origin == to)
                && !out.iter().any(|(named, _)| *named == from)
            {
                out.push((from, cost));
            }
        }
        for (origin, links) in members {
            if origin == me_id {
                assert!(
                    handle.feed_topology(handle.link_vector(links)),
                    "the vector of the handle feeds the topology"
                );
                continue;
            }
            let (node, _) = nodes
                .iter()
                .find(|(node, _)| AppId::new(node.public()) == origin)
                .expect("a member of the mesh");
            let _ = handle.feed_topology(crate::LinkVector::signed(
                node,
                JsUint::saturating(topology::wall_clock_ms()),
                iroh::EndpointAddr::new(underlay_secret(node).public()),
                links,
            ));
        }
    }

    /// A handle on a loopback underlay that knows two node-disjoint routes to
    /// `dst`: a short one, `short -> dst`, and a long one, `long_a -> long_b -> dst`.
    /// Returns the handle and the hops, each as `(app id, underlay id)`.
    async fn handle_with_two_routes() -> (MultihopHandle, [(AppId, UnderlayId); 4]) {
        let me = SecretKey::from_bytes(&[61; 32]);
        let handle =
            MultihopHandle::new(&me, loopback_underlay(&me).await, HandleConfig::default())
                .expect("underlay on the derived key");
        let nodes = [62_u8, 63, 64, 65].map(|seed| SecretKey::from_bytes(&[seed; 32]));
        let [short, long_a, long_b, dst] = nodes.each_ref().map(|node| AppId::new(node.public()));
        feed_mutual_mesh(
            &handle,
            &me,
            &[
                (&nodes[0], vec![(dst, 1)]),
                (&nodes[1], vec![(long_b, 1)]),
                (&nodes[2], vec![(dst, 1)]),
                (&nodes[3], vec![]),
            ],
            vec![(short, 1), (long_a, 1)],
        );
        let hops = nodes.map(|node| {
            (
                AppId::new(node.public()),
                UnderlayId::new(underlay_secret(&node).public()),
            )
        });
        (handle, hops)
    }

    fn first_hop_of(handle: &MultihopHandle, dst: AppId) -> AppId {
        handle.next_hop_of(dst).expect("a next hop toward dst")
    }

    #[test]
    fn the_shorter_route_is_chosen_while_its_first_hop_is_not_refused() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (handle, [(short, _), _, _, (dst, _)]) = handle_with_two_routes().await;
            assert_eq!(
                first_hop_of(&handle, dst),
                short,
                "the shorter route is chosen while its first hop is not refused"
            );
        });
    }

    /// The table has a way to a destination that a neighbor reaches, and has none for an unknown destination. The
    /// gate is not read: a pinned connection lives through the moment at which a new writer is refused.
    #[test]
    fn the_table_has_a_way_also_while_the_gate_refuses_every_hop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (
                handle,
                [
                    (short, short_underlay),
                    (long_a, long_underlay),
                    _,
                    (dst, _),
                ],
            ) = handle_with_two_routes().await;
            let unknown = AppId::new(SecretKey::from_bytes(&[99; 32]).public());

            assert!(handle.has_route_in_table(dst), "a neighbor reaches dst");
            assert!(
                !handle.has_route_in_table(unknown),
                "no vector names an unknown destination"
            );

            handle
                .inner
                .forwarder
                .hold_hop_for_test(short_underlay, short);
            handle
                .inner
                .forwarder
                .hold_hop_for_test(long_underlay, long_a);
            assert!(
                handle.has_route_in_table(dst),
                "the gate refuses both neighbors now, and the table still has the way"
            );
        });
    }

    #[test]
    fn a_route_whose_first_hop_is_refused_now_gives_way_to_the_longer_one() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (handle, [(short, short_underlay), (long_a, _), _, (dst, _)]) =
                handle_with_two_routes().await;
            handle
                .inner
                .forwarder
                .hold_hop_for_test(short_underlay, short);
            assert!(
                handle.stuck_hops().next().is_none(),
                "refused now, not past the deadline: the link vector still names the hop"
            );
            assert_eq!(
                first_hop_of(&handle, dst),
                long_a,
                "a route whose first hop is refused gives way to the longer one"
            );
        });
    }

    #[test]
    fn a_direct_route_whose_destination_is_refused_gives_way_to_a_route_through_a_third() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The shape of a cell through a third member: the shortest route is the
            // direct edge, and its first hop is the destination itself. It has no
            // interior hop, so a search for disjoint routes stops after it.
            let me = SecretKey::from_bytes(&[71; 32]);
            let handle =
                MultihopHandle::new(&me, loopback_underlay(&me).await, HandleConfig::default())
                    .expect("underlay on the derived key");
            let (via, dst) = (
                SecretKey::from_bytes(&[72; 32]),
                SecretKey::from_bytes(&[73; 32]),
            );
            feed_mutual_mesh(
                &handle,
                &me,
                &[(&via, vec![(AppId::new(dst.public()), 1)]), (&dst, vec![])],
                vec![(AppId::new(dst.public()), 1), (AppId::new(via.public()), 1)],
            );
            let dst_id = AppId::new(dst.public());
            assert_eq!(first_hop_of(&handle, dst_id), dst_id, "direct");

            handle.inner.forwarder.hold_hop_for_test(
                UnderlayId::new(underlay_secret(&dst).public()),
                AppId::new(dst.public()),
            );
            assert_eq!(
                first_hop_of(&handle, dst_id),
                AppId::new(via.public()),
                "the way through a third peer takes over when the destination is refused"
            );
        });
    }

    /// A handle that knows a native route to `dst` of three hops (`a1`, `a2`, `dst`) and a route
    /// of two hops through a browser (`tab`), whose own links cost ten times a native link
    /// (decision D5). Returns the handle and the hops as `(app id, underlay id)`.
    async fn handle_with_a_native_and_a_browser_route() -> (MultihopHandle, [(AppId, UnderlayId); 4])
    {
        let me = SecretKey::from_bytes(&[91; 32]);
        let handle =
            MultihopHandle::new(&me, loopback_underlay(&me).await, HandleConfig::default())
                .expect("underlay on the derived key");
        let nodes = [92_u8, 93, 94, 95].map(|seed| SecretKey::from_bytes(&[seed; 32]));
        let [a1, a2, tab, dst] = nodes.each_ref().map(|node| AppId::new(node.public()));
        feed_mutual_mesh(
            &handle,
            &me,
            &[
                (&nodes[0], vec![(a2, 10)]),
                (&nodes[1], vec![(dst, 10)]),
                (&nodes[2], vec![(dst, 100)]),
                (&nodes[3], vec![]),
            ],
            vec![(a1, 10), (tab, 10)],
        );
        let hops = nodes.map(|node| {
            (
                AppId::new(node.public()),
                UnderlayId::new(underlay_secret(&node).public()),
            )
        });
        (handle, hops)
    }

    #[test]
    fn a_native_route_is_chosen_over_a_shorter_route_through_a_browser() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (handle, [(a1, _), _, _, (dst, _)]) =
                handle_with_a_native_and_a_browser_route().await;
            assert_eq!(
                first_hop_of(&handle, dst),
                a1,
                "a native route beats a shorter route through a browser"
            );
        });
    }

    #[test]
    fn the_browser_route_is_chosen_when_the_only_native_first_hop_is_refused() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (handle, [(a1, a1_underlay), _, (tab, _), (dst, _)]) =
                handle_with_a_native_and_a_browser_route().await;
            handle.inner.forwarder.hold_hop_for_test(a1_underlay, a1);
            assert_eq!(
                first_hop_of(&handle, dst),
                tab,
                "the browser is the way out"
            );
        });
    }

    #[test]
    fn a_refused_browser_first_hop_does_not_change_the_native_route() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (handle, [(a1, _), _, (tab, tab_underlay), (dst, _)]) =
                handle_with_a_native_and_a_browser_route().await;
            handle.inner.forwarder.hold_hop_for_test(tab_underlay, tab);
            assert_eq!(
                first_hop_of(&handle, dst),
                a1,
                "a refused browser first hop leaves the native route in place"
            );
        });
    }

    #[test]
    fn the_address_lookup_answers_the_destination_while_a_next_hop_exists() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use iroh::address_lookup::AddressLookup as _;
            use n0_future::StreamExt as _;
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network_iroh_multihop_transport::underlay",
                "multihop underlay stays on the relay: this hop is not advertised as a link",
            );
            let (
                handle,
                [
                    (short, short_underlay),
                    (long_a, long_underlay),
                    _,
                    (dst, _),
                ],
            ) = handle_with_two_routes().await;
            let first_hop_resolved = || async {
                let lookup = handle.address_lookup();
                let mut answers = lookup.resolve(dst.get()).expect("the lookup answers");
                let item = answers.next().await.expect("an item").expect("no error");
                let mut addrs = item.endpoint_info().addrs();
                let custom_addr = addrs.find(|address| address.is_custom());
                let custom: iroh_base::CustomAddr = custom_addr
                    .map(|address| {
                        let iroh::TransportAddr::Custom(custom) = address else {
                            unreachable!("is_custom was true");
                        };
                        custom.clone()
                    })
                    .expect("a custom address");
                Destination::decode(&custom)
                    .expect("a destination")
                    .app_id()
            };
            assert_eq!(
                first_hop_resolved().await,
                dst,
                "the address lookup answers the address of the destination, and no way to it"
            );
            handle
                .inner
                .forwarder
                .hold_hop_for_test(short_underlay, short);
            assert_eq!(
                first_hop_resolved().await,
                dst,
                "the address does not change when the gate refuses a first hop: it holds no route"
            );
            handle
                .inner
                .forwarder
                .hold_hop_for_test(long_underlay, long_a);
            assert!(
                handle.address_lookup().resolve(dst.get()).is_some(),
                "a node whose neighbors all wait for a path has a next hop: the lookup answers"
            );
            handle
                .inner
                .forwarder
                .stick_hop_for_test(short_underlay, short);
            handle
                .inner
                .forwarder
                .stick_hop_for_test(long_underlay, long_a);
            assert!(
                handle.address_lookup().resolve(dst.get()).is_none(),
                "the lookup answers nothing while every neighbor on a way is stuck"
            );
        });
    }

    /// The next hop of this node toward a destination: through a neighbor for a far node, the node itself for
    /// a neighbor. A destination that no vector names has none.
    #[test]
    fn the_next_hop_is_the_first_neighbor_on_the_way_and_a_stranger_has_none() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let relay: iroh::RelayUrl = "http://127.0.0.1:1/".parse().expect("a relay url");
            let secrets = [91_u8, 92, 93, 94].map(|seed| SecretKey::from_bytes(&[seed; 32]));
            let [alice, carol, bob, stranger] = &secrets;
            let with_relay = |secret: &SecretKey| {
                iroh::EndpointAddr::new(underlay_secret(secret).public())
                    .with_relay_url(relay.clone())
            };
            let handle = MultihopHandle::new(
                alice,
                loopback_underlay(alice).await,
                HandleConfig::default(),
            )
            .expect("a handle");
            let app = |key: &SecretKey| AppId::new(key.public());
            for (node, links) in [
                (alice, vec![(app(carol), 1)]),
                (carol, vec![(app(alice), 1), (app(bob), 1)]),
                (bob, vec![(app(carol), 1)]),
            ] {
                let _ = handle.feed_topology(crate::LinkVector::signed(
                    node,
                    JsUint::saturating(topology::wall_clock_ms()),
                    with_relay(node),
                    links,
                ));
            }
            assert_eq!(
                handle.next_hop_of(app(bob)),
                Some(app(carol)),
                "the way to bob goes through carol"
            );
            assert_eq!(
                handle.next_hop_of(app(carol)),
                Some(app(carol)),
                "a neighbor is its own next hop"
            );
            assert!(
                handle.next_hop_of(app(stranger)).is_none(),
                "a node that no vector names has no next hop"
            );
        });
    }

    #[test]
    fn a_browser_adds_the_browser_floor_to_each_of_its_links() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            HandleConfig::default().link_cost,
            NATIVE_LINK_FLOOR,
            "the native config keeps the native floor"
        );
        assert_eq!(
            HandleConfig::for_browser().link_cost,
            BROWSER_LINK_FLOOR + NATIVE_LINK_FLOOR,
            "the browser config adds the browser floor"
        );
        // The cost is the only difference.
        assert_eq!(
            HandleConfig {
                link_cost: HandleConfig::default().link_cost,
                ..HandleConfig::for_browser()
            },
            HandleConfig::default(),
            "the browser handle config has the browser link cost"
        );
        // It stays finite: the graph drops a link of infinite cost, and with it the browser as a hop.
        assert!(
            link_metric::LinkMetric::new(HandleConfig::for_browser().link_cost).is_usable(),
            "the browser floor is a usable cost"
        );
    }

    /// A link with no reading costs the floor and the unknown part. A measure that stays inside the
    /// band of the cost that went out keeps it, one that leaves the band moves it, and a vector
    /// between two ticks keeps the cost that went out whatever the measure says.
    #[test]
    fn the_advertised_cost_of_a_link_follows_its_measure_on_the_tick_only() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let secret = SecretKey::from_bytes(&[93; 32]);
            let handle = MultihopHandle::new(
                &secret,
                loopback_underlay(&secret).await,
                HandleConfig::default(),
            )
            .expect("a handle");
            let peer = AppId::new(SecretKey::from_bytes(&[94; 32]).public());
            // The cost of the link, in a vector that goes out.
            let cost = |refresh| {
                let costs: Vec<(AppId, u32)> = handle.link_costs([peer], refresh).collect();
                let _ = handle.link_vector(costs.clone());
                costs[0].1
            };
            assert_eq!(
                cost(CostRefresh::Measure),
                NATIVE_LINK_FLOOR + UNKNOWN_PART,
                "a link with no reading"
            );
            handle
                .inner
                .forwarder
                .set_rtt_for_test(peer, Duration::from_millis(40));
            assert_eq!(
                cost(CostRefresh::Keep),
                NATIVE_LINK_FLOOR + UNKNOWN_PART,
                "between two ticks the cost that went out stays"
            );
            assert_eq!(
                cost(CostRefresh::Measure),
                NATIVE_LINK_FLOOR + 40,
                "the tick takes the measure, which left the band"
            );
            handle
                .inner
                .forwarder
                .set_rtt_for_test(peer, Duration::from_millis(44));
            assert_eq!(
                cost(CostRefresh::Measure),
                NATIVE_LINK_FLOOR + 40,
                "a measure inside the band keeps the cost"
            );
            handle
                .inner
                .forwarder
                .set_rtt_for_test(peer, Duration::from_millis(90));
            let held_back: Vec<(AppId, u32)> =
                handle.link_costs([peer], CostRefresh::Measure).collect();
            assert_eq!(
                held_back[0].1,
                NATIVE_LINK_FLOOR + 90,
                "a measure out of the band moves it"
            );
            assert_eq!(
                cost(CostRefresh::Keep),
                NATIVE_LINK_FLOOR + 40,
                "a vector that did not go out leaves the cost that went out"
            );
            assert_eq!(
                cost(CostRefresh::Measure),
                NATIVE_LINK_FLOOR + 90,
                "the next vector that goes out takes the measure"
            );
            let _ = handle.remove_origin(peer);
            assert_eq!(
                cost(CostRefresh::Keep),
                NATIVE_LINK_FLOOR + UNKNOWN_PART,
                "a peer that left has no measure and no cost that went out"
            );
            handle.close().await;
        });
    }

    #[test]
    fn a_handle_reports_the_link_cost_of_its_config() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let secret = SecretKey::from_bytes(&[91; 32]);
            let native = MultihopHandle::new(
                &secret,
                loopback_underlay(&secret).await,
                HandleConfig::default(),
            )
            .expect("a handle");
            assert_eq!(
                native.link_cost(),
                NATIVE_LINK_FLOOR,
                "a native handle reports the native floor"
            );
            let other = SecretKey::from_bytes(&[92; 32]);
            let browser = MultihopHandle::new(
                &other,
                loopback_underlay(&other).await,
                HandleConfig::for_browser(),
            )
            .expect("a handle");
            assert_eq!(
                browser.link_cost(),
                BROWSER_LINK_FLOOR + NATIVE_LINK_FLOOR,
                "a browser handle reports the browser floor"
            );
        });
    }

    /// The next hop of a node follows its own table and its own gate: the shorter way while its first hop admits,
    /// the longer way as soon as the first hop waits for a path (no wait for the deadline, no new address), the
    /// shorter way again when every neighbor waits (the cells wait in the queue), and no next hop when every
    /// neighbor on a way is stuck.
    #[test]
    fn the_next_hop_switches_when_a_hop_waits_holds_when_all_wait_and_has_none_when_all_are_stuck()
    {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network_iroh_multihop_transport::underlay",
                "multihop underlay stays on the relay: this hop is not advertised as a link",
            );
            let (
                handle,
                [
                    (short, short_underlay),
                    (long_a, long_underlay),
                    _,
                    (dst, _),
                ],
            ) = handle_with_two_routes().await;
            let next = |from: Option<AppId>| {
                handle
                    .inner
                    .forwarder
                    .next_hop(dst, from, HopBudget::ORIGIN)
            };

            assert_eq!(next(None), NextHop::Forward(short), "the shorter way");
            assert_eq!(
                next(Some(short)),
                NextHop::TurnedBack,
                "not back to where it came from"
            );

            handle
                .inner
                .forwarder
                .hold_hop_for_test(short_underlay, short);
            assert_eq!(
                next(None),
                NextHop::Forward(long_a),
                "the shorter way waits for a path now, and the longer way admits"
            );

            handle
                .inner
                .forwarder
                .hold_hop_for_test(long_underlay, long_a);
            assert_eq!(
                next(None),
                NextHop::Forward(short),
                "both neighbors wait: the node holds its cells for the shorter way, it does not refuse them"
            );

            handle
                .inner
                .forwarder
                .stick_hop_for_test(short_underlay, short);
            handle
                .inner
                .forwarder
                .stick_hop_for_test(long_underlay, long_a);
            assert_eq!(next(None), NextHop::Unreachable, "both neighbors are stuck");
            assert!(
                handle.route_addr(dst).is_none(),
                "no address while no way is open"
            );
            assert!(
                handle.has_route_in_table(dst),
                "the table still has the way: a pin lives through a refusal"
            );
        });
    }

    #[test]
    fn two_nodes_whose_underlays_only_meet_on_the_relay_advertise_no_usable_route() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network_iroh_multihop_transport::underlay",
                "multihop underlay stays on the relay: this hop is not advertised as a link",
            );
            let (url, _server) = test_support::relay_server().await;
            let (alice, bob) = (
                SecretKey::from_bytes(&[41; 32]),
                SecretKey::from_bytes(&[42; 32]),
            );
            let (first, second) = (
                relay_only_handle(&alice, &url).await,
                relay_only_handle(&bob, &url).await,
            );
            let (first_id, second_id) = (AppId::new(alice.public()), AppId::new(bob.public()));
            assert_eq!(
                first.link_vector(vec![(second_id, 10)]).links.len(),
                1,
                "a link before any cell"
            );

            // Each end holds the vector of the other: a route names a hop by ids, and the
            // forwarder dials the address that the hop signed.
            let _ = first.feed_topology(second.link_vector(Vec::new()));
            let _ = second.feed_topology(first.link_vector(Vec::new()));

            // Traffic each way: the gate refuses it, since only the relay is open.
            for (from, from_id, to_id) in [
                (&first, first_id, second_id),
                (&second, second_id, first_id),
            ] {
                let cell = Cell {
                    dst: to_id,
                    src: from_id,
                    hops_left: cell::MAX_CELL_HOPS,
                    packet: vec![1, 2, 3],
                };
                let deadline = std_Instant::now() + Duration::from_secs(8);
                while from.stuck_hops().next().is_none() && std_Instant::now() < deadline {
                    from.inner.forwarder.enqueue(to_id, cell.clone());
                    time::sleep(Duration::from_millis(150)).await;
                }
            }

            let (from_a, from_b) = (
                first.link_vector(vec![(second_id, 10)]),
                second.link_vector(vec![(first_id, 10)]),
            );
            assert!(
                from_a.links.is_empty() && from_b.links.is_empty(),
                "no stuck hop is advertised"
            );
            assert!(
                first.feed_topology(from_a) && first.feed_topology(from_b),
                "nodes whose underlays only meet on the relay advertise no usable route"
            );
            assert!(
                first.topology_view().edges.is_empty(),
                "so no route is computed"
            );
        });
    }
}
