use crate::{beacon, transport};
use iroh_gossip::{api, net, proto};
#[cfg(all(unix, feature = "host"))]
use std::fs::{File, OpenOptions};
#[cfg(all(unix, feature = "host"))]
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
#[cfg(all(unix, feature = "host"))]
use std::time::Instant;
use std::{mem, sync};
#[cfg(feature = "host")]
use tokio::task;
#[cfg(all(unix, feature = "host"))]
use tokio::time;
mod injected_endpoint;
mod setup_kind;
mod setup_params;

use crate::transport::UdpTransport;

use anyhow::Result;

#[cfg(feature = "host")]
use super::DaemonHolder;
#[cfg(all(unix, feature = "host"))]
use super::daemon_lock::DaemonLock;
#[cfg(all(unix, feature = "host"))]
use super::foreign_file::{ForeignFile, check_state_path};
#[cfg(all(unix, feature = "host"))]
use super::key_file::{KeyFile, RUN_AT, parse_run};
use super::key_lock::KeyLock;
#[cfg(all(unix, feature = "host"))]
use super::locks_folder::{LOCKS_FOLDER_CAP, LocksFolder};
use super::setup_error::SetupError;
use super::shutdown::OwnedEndpoints;
#[cfg(all(unix, feature = "host"))]
use super::shutdown::Owner;
use iroh::{Endpoint, RelayUrl};
use rand::RngCore;
use tokio::sync::{mpsc, oneshot};
#[cfg(all(unix, feature = "host"))]
use zeroize::Zeroizing;

use crate::gossip::event::{NodeEvent, NodeSink};
#[cfg(all(unix, feature = "host"))]
use crate::gossip::held_by_earlier_run::HeldByEarlierRun;
use crate::lookup;
use crate::protocol::crypto::Password;
use crate::protocol::meshes::{LookupOpts, Mesh, MeshConfig, MeshName, Transport};
use crate::protocol::{MeshId, Nickname};
#[cfg(all(unix, feature = "host"))]
use crate::util::js_number::JsUint;
use crate::util::tuning::{RELAY_RUNG_PROBE, SETUP_RUNG_READ};
use lookup::{
    ProbeAnswer, StoppableTask, add_peer_addr, build_mesh, relay_list, select_bootstrap_rung,
};

use crate::beacon::RendezvousParams;
use crate::lifecycle;

use super::config::{
    EndpointOwner, Endpoints, MeshSpec, RendezvousConfig, RuntimeConfig, TransportSet,
};
use super::state::RunKeys;
use super::{CoHostPolicy, DriverMode, EventLoopConfig};

use crate::gossip::split;
use crate::protocol::meshes::RelayChoice;
use crate::protocol::{Seed, SymmetricKey, TransportPolicy as crate_TransportPolicy, identity};
#[cfg(any(feature = "host", feature = "multihop"))]
use crate::transport::underlay_webrtc;
use crate::transport::webrtc;
use crate::util::{clock, consts, tuning};
use iroh::address_lookup::memory;
use iroh::protocol::{Router, Router as iroh_Router};

pub use injected_endpoint::InjectedEndpoint;
pub use setup_kind::SetupKind;
pub use setup_params::{LiveCount, SetupParams};
/// Build the `RendezvousParams` for a mesh. `id` is the well-known
/// rendezvous `EndpointId`; `bind_port` is `Some` only for private
/// meshes (the deterministic loopback port — public is ephemeral and
/// pkarr-discoverable).
fn rendezvous_params(
    mesh: &Mesh,
    topic_id: proto::TopicId,
    lookups: &LookupOpts,
    options: lookup::TransportOpts,
    rung_tx: mpsc::UnboundedSender<lookup::RungDecision>,
) -> RendezvousParams {
    let bind_ports = if mesh.is_loopback() {
        mesh.rendezvous_ports().to_vec()
    } else {
        Vec::new()
    };
    // Optimistic rung 0 — the first list rung, **unprobed**, so setup
    // (and the joiner's `ready`) never blocks on a relay handshake. A
    // backgrounded probe (`spawn_startup_rung_confirmation`) and the
    // beacon's own liveness self-monitor correct it off the event loop
    // via `rung_tx` if rung 0 turns out to be unreachable. Empty for
    // private / relay-disabled ⇒ `None`.
    let bootstrap_relay = relay_list(&lookups.relay_lookup).next();
    let relay_transport = mesh.config().transport.allows(Transport::Relay);
    RendezvousParams {
        topic_id,
        secret: mesh.rendezvous_secret(),
        bind_ports,
        id: mesh.rendezvous_id(),
        lookups: lookups.clone(),
        bind_options: lookup::bind_only(options),
        relay_transport: transport::PayloadPath::from(relay_transport),
        bootstrap_relay,
        rung_tx,
        beacon_begun: transport::BeaconBegun::default(),
    }
}

/// Confirm the optimistic rung 0 **off the event loop**: walk the list
/// once (the only relay handshakes setup pays, and detached so `ready`
/// is already out) and, if the first *reachable* rung differs from rung
/// 0, publish it through `rung_tx`. Covers a rung-0-down-at-start for
/// both creator and joiner; the joiner has no beacon self-monitor, so
/// this is its only startup correction. `None` for an empty (private /
/// relay-disabled) list.
fn spawn_startup_rung_confirmation(
    list: Vec<RelayUrl>,
    rung_tx: mpsc::UnboundedSender<lookup::RungDecision>,
) -> Option<StoppableTask> {
    if list.is_empty() {
        return None;
    }
    Some(StoppableTask::spawn(|stopped| async move {
        let confirmed = select_bootstrap_rung(&list, RELAY_RUNG_PROBE, Some(&stopped)).await;
        if stopped.has_changed().is_err() {
            // A departure ended the walk: its `None` is not a verdict.
            return;
        }
        // The setup homes on the first rung of the list, so a verdict that is that rung is no news.
        if confirmed != list.first().cloned() {
            let _ = rung_tx.send(lookup::RungDecision::at_startup(confirmed));
        }
    }))
}

/// The rungs of the ladder that a member offers in the rendezvous address it registers at setup,
/// from what each busy rung answered to a probe: only a rung read as ours. A rung that nobody has
/// read can be the rung of another mesh, whose beacon would end the dial with its own identity.
/// A rung that says nothing, or refuses, is not offered either: the member reads the ladder while
/// it is not meshed (`read_ladder_while_unmeshed`, for every policy, a `discover` session included),
/// and admits the rung that answers as ours. A silent rung is asked again and stays out until it
/// answers.
pub(crate) fn rungs_offered_at_setup(read: &[(u16, ProbeAnswer)]) -> Vec<u16> {
    read.iter()
        .filter(|(_, answer)| matches!(answer, ProbeAnswer::Ours))
        .map(|(port, _)| *port)
        .collect()
}

/// Pre-register `rendezvous_id`'s address so a cold joiner reaches it
/// with **zero address-lookup wait** — a creator-independent bootstrap
/// that needs no discovery query to make the first dial:
///
/// - **loopback-only**: the loopback ladder rungs of `offered`, those that
///   were read as serving our beacon (iroh's node-id dial reaches whichever
///   of them our beacon bound; see `crate::beacon`). A rung that nobody has
///   proven to be ours stays out: other meshes on the host derive ladders
///   from their own seeds, the ports can coincide, and a dial that meets the
///   beacon of another mesh ends on its identity. The member reads the busy
///   rungs of the ladder (`beacon::read_ladder`) and admits the rung that
///   answers as ours, a few hundred ms after the beacon binds.
/// - **reachable across machines**: the seed-derived `rendezvous_id` at
///   **every rung** of the relay choice, and at the rung of the walk
///   (`params.bootstrap_relay`). The beacon homes on one rung of the list
///   (`beacon::beacon_lookups`), the rung that its own walk read, and a
///   peer's walk can read another one. An address with every rung reaches
///   the beacon on whichever it is, so this is a real relay-direct dial, no
///   DNS/DHT/mDNS round-trip. DHT/mDNS stay wired as the eternal/LAN
///   backstop if every rung is ever unreachable.
///
/// Also re-asserted by the daemon's hard-heal path (resume / silent
/// partition): the startup hint may now point at a dead path, so the
/// relay-homed `rendezvous_id` address is registered again before the
/// long re-bootstrap probe.
/// The address itself comes from [`crate::beacon::rendezvous_addr`], shared
/// with the rival probe's dial target: the probe asks whether anyone serves
/// the identity *a joiner would reach*, so the two must name the same place or
/// it is answering a different question.
pub(crate) fn register_rendezvous(
    book: &memory::MemoryLookup,
    params: &RendezvousParams,
    offered: &[u16],
) {
    // Relay disabled (not in the allowlist) or private without a port ladder:
    // nothing to pre-register — joiners resolve the rendezvous id via
    // mDNS/DHT only.
    // Only the rungs in `offered`: a dial of the id tries every address that the endpoint knows
    // for it, and a listener of another identity on one of them (another mesh whose ladder shares
    // the port, or another program) ends the dial with its answer.
    let Some(address) = beacon::rendezvous_addr_offering(params, offered) else {
        return;
    };
    if params.bind_ports.is_empty() {
        tracing::info!(
            target: "habilis_network::lookup",
            relay = ?params.bootstrap_relay,
            "pre-registered rendezvous at the relay rung for zero-lookup dial"
        );
    } else {
        // Explicit target: needs RendezvousParams, so can't live in lookups.
        tracing::info!(
            target: "habilis_network::lookup",
            rungs = params.bind_ports.len(),
            "pre-registered rendezvous on the loopback port ladder"
        );
    }
    add_peer_addr(book, address);
}

/// [`register_rendezvous`] again, for a member that registered it before: the hint of the rendezvous
/// is asserted again, and a rung leaves the book and the endpoint only on evidence that it is not
/// ours (`RungWatch::not_ours_rungs`: read as foreign, or refused). The endpoint keeps the address
/// that it was told for the id (`settle_on_rung`) and, in the iroh fork, does not read the book again
/// for an id that it knows while a non-relay path is selected, as it is on the loopback ladder, so a
/// rung that a dial would meet another identity on must leave it too. A rung that
/// nobody read lately stays: the absence of a reading says nothing, and a member that is meshed does
/// not read the ladder. The rung of the holder, in particular, stays after a stall.
pub(crate) async fn reregister_rendezvous(
    book: &memory::MemoryLookup,
    peer: &Endpoint,
    params: &RendezvousParams,
    rungs: &beacon::RungWatch,
) {
    let not_ours = rungs.not_ours_rungs();
    beacon::forget_rungs(params, peer, book, |port| not_ours.contains(&port)).await;
    register_rendezvous(book, params, &rungs.offered_rungs());
}

/// Build the endpoint, subscribe to the topic, and produce a ready
/// `EventLoopConfig`. Shared by the `create` / `join` CLI paths and
/// the in-process sessions.
///
/// Output ordering differs by design: `Create` prints the mesh ID to
/// stderr, then `info`, then `ready`; `Join` emits `ready` then `info`.
/// The unicast inbound channel + its Router acceptor. The acceptor forwards
/// received `UNICAST_ALPN` frames to the returned receiver, which the event
/// loop drains into `gossip::ingest`. Bounded so a flooding peer can't
/// back-pressure the loop (a dropped frame is not repaired until the loss repair lands).
fn unicast_inbox(
    relay_transport: transport::PayloadPath,
    admission: transport::SignalAdmission,
) -> (
    mpsc::Receiver<transport::UnicastFrame>,
    transport::UnicastAcceptor,
) {
    let (tx, rx): (
        mpsc::Sender<transport::UnicastFrame>,
        mpsc::Receiver<transport::UnicastFrame>,
    ) = mpsc::channel(consts::UNICAST_INBOX_CAP);
    (
        rx,
        transport::UnicastAcceptor::new(tx, relay_transport, admission),
    )
}

/// The chunk request channel and its Router acceptor. The acceptor hands each request of `CHUNKS_ALPN` to the
/// returned receiver, which the event loop answers from its state. Bounded, so a flooding peer cannot
/// back-pressure the loop: a request over the cap gets the absent answer.
fn chunk_inbox(
    relay_transport: transport::PayloadPath,
    admission: transport::SignalAdmission,
) -> (
    mpsc::Receiver<transport::ChunkAsk>,
    transport::ChunkAcceptor,
) {
    let (tx, rx): (
        mpsc::Sender<transport::ChunkAsk>,
        mpsc::Receiver<transport::ChunkAsk>,
    ) = mpsc::channel(tuning::CHUNK_INBOX_CAP);
    (
        rx,
        transport::ChunkAcceptor::new(tx, relay_transport, admission),
    )
}

/// The multihop handle that `build_member_endpoint` returns: the real one when the `multihop`
/// feature is on, a placeholder that is always `None` when it is off.
#[cfg(all(feature = "multihop", not(feature = "host")))]
type MultihopSlot = Option<habilis_network_iroh_multihop_transport::MultihopHandle>;
#[cfg(all(not(feature = "multihop"), not(feature = "host")))]
type MultihopSlot = Option<()>;
/// The `WebRTC` leg of the multihop underlay that `build_member_endpoint` returns, likewise.
#[cfg(all(feature = "multihop", not(feature = "host")))]
type UnderlaySlot = Option<underlay_webrtc::UnderlayWebRtc>;
#[cfg(all(not(feature = "multihop"), not(feature = "host")))]
type UnderlaySlot = Option<()>;

/// Build this member's peer endpoint, registering the multi-hop transport
/// (and standing up its underlay) when the mesh policy has `multihop`. The
/// multi-hop and `WebRTC` transports share the one endpoint and its one key.
#[cfg(feature = "host")]
async fn build_member_endpoint(
    build: &SetupBuild<'_>,
    topic: proto::TopicId,
    injected: Option<InjectedEndpoint>,
) -> Result<(
    Endpoint,
    Option<habilis_network_iroh_multihop_transport::MultihopHandle>,
    habilis_network_iroh_webrtc_transport::WebRtcHandle,
    transport::SignalAdmission,
    Option<underlay_webrtc::UnderlayWebRtc>,
)> {
    if let Some(injected) = injected {
        // Shared endpoint: no key to mint, nothing to bind. `InjectedEndpoint::bind`
        // built it, and checked that its handles carry its key. The mesh policy
        // decides multi-hop, as it does for an endpoint the engine builds: a handle
        // on a mesh whose list has no `multihop` (or on a node with no UDP) is
        // dropped, so no vector is advertised or taken in and no route resolves.
        let had_multihop = injected.multihop.is_some();
        let multihop = injected.multihop.filter(|_| build.multihop);
        if had_multihop && multihop.is_none() {
            tracing::info!(
                target: "habilis_network::lookup",
                "the mesh policy has no multihop for this node: the injected multihop handle is not used"
            );
        }
        lookup::check_injected_against_mesh(
            &injected.endpoint,
            multihop.as_ref().is_some_and(
                habilis_network_iroh_multihop_transport::MultihopHandle::relay_payload,
            ),
            build.lookups,
            build.relay_transport.relay_allowed(),
            injected.chooses_home,
        )?;
        // The caller built the underlay of its handle itself, so there is no
        // `WebRTC` leg on it.
        return Ok((
            injected.endpoint,
            multihop,
            injected.webrtc,
            injected.admission,
            None,
        ));
    }
    // Made before the endpoint, because the endpoint reports its connections
    // to this table from the first handshake on.
    let admission = build.admission.clone();
    if build.multihop {
        // The cap also bounds the sessions of the underlay: it holds one to each known member that needs one.
        let (endpoint, handle, webrtc, underlay_webrtc) = lookup::build_peer_multihop_with(
            build.lookups,
            build.transports,
            Some(&admission),
            lookup::multihop_handle_config(build.relay_transport),
            lookup::underlay_cap(build.max_connections),
            Some(topic),
            // The mesh tells its members a new address.
            lookup::HomePolicy::FollowFastest,
        )
        .await?;
        Ok((endpoint, Some(handle), webrtc, admission, underlay_webrtc))
    } else {
        let (endpoint, webrtc) = lookup::build_peer_webrtc_with(
            build.lookups,
            build.transports,
            Some(&admission),
            lookup::LanService::OfTheMember,
            lookup::HomePolicy::FollowFastest,
        )
        .await?;
        Ok((endpoint, None, webrtc, admission, None))
    }
}

/// Off a host (a browser): the multihop transport is built when the mesh policy has it and the
/// node has a direct path (`build.multihop`), with the link cost of a browser, so that routes
/// avoid it as a hop; otherwise the endpoint is the plain peer one. The underlay has no IP
/// sockets, and rides `WebRTC` and the relay.
#[cfg(not(feature = "host"))]
async fn build_member_endpoint(
    build: &SetupBuild<'_>,
    topic: proto::TopicId,
    injected: Option<InjectedEndpoint>,
) -> Result<(
    Endpoint,
    MultihopSlot,
    habilis_network_iroh_webrtc_transport::WebRtcHandle,
    transport::SignalAdmission,
    UnderlaySlot,
)> {
    if let Some(injected) = injected {
        // A browser has no multi-hop underlay, so a multihop handle that the caller
        // passed is ignored here, and the endpoint is used as it is.
        lookup::check_injected_against_mesh(
            &injected.endpoint,
            false,
            build.lookups,
            build.relay_transport.relay_allowed(),
            injected.chooses_home,
        )?;
        return Ok((
            injected.endpoint,
            None,
            injected.webrtc,
            injected.admission,
            None,
        ));
    }
    #[cfg(not(feature = "multihop"))]
    let _ = topic;
    let admission = build.admission.clone();
    #[cfg(feature = "multihop")]
    if build.multihop {
        let (endpoint, handle, webrtc, underlay_webrtc) = lookup::build_peer_multihop_with(
            build.lookups,
            build.transports,
            Some(&admission),
            lookup::browser_handle_config(build.relay_transport),
            lookup::underlay_cap(build.max_connections),
            Some(topic),
            // The mesh tells its members a new address.
            lookup::HomePolicy::FollowFastest,
        )
        .await?;
        return Ok((endpoint, Some(handle), webrtc, admission, underlay_webrtc));
    }
    let (endpoint, webrtc) = lookup::build_peer_webrtc_with(
        build.lookups,
        build.transports,
        Some(&admission),
        lookup::LanService::OfTheMember,
        lookup::HomePolicy::FollowFastest,
    )
    .await?;
    Ok((endpoint, None, webrtc, admission, None))
}

/// The endpoint and its `WebRTC` transport must share one key: the transport
/// advertises `custom_addr(local_id)`, so a mismatch is silent, and every `WebRTC`
/// dial goes to an address nobody listens on.
fn check_webrtc_key(
    bound: iroh::EndpointId,
    webrtc: &habilis_network_iroh_webrtc_transport::WebRtcHandle,
) -> Result<()> {
    let advertised = webrtc.transport().local_id();
    anyhow::ensure!(
        bound == advertised,
        "injected endpoint binds {bound} but its WebRTC transport advertises \
         {advertised}; they must share one key or every WebRTC dial goes nowhere"
    );
    Ok(())
}

/// The hop identity of the multi-hop handle is the key the endpoint binds, or a
/// route that names this peer reaches nobody. Its underlay has a key of its own,
/// see `build_peer_multihop`.
#[cfg(feature = "multihop")]
fn check_hop_key(
    bound: iroh::EndpointId,
    multihop: Option<&habilis_network_iroh_multihop_transport::MultihopHandle>,
) -> Result<()> {
    if let Some(handle) = multihop {
        let hop_identity = handle.app_id().get();
        anyhow::ensure!(
            bound == hop_identity,
            "injected endpoint binds {bound} but its multihop handle has hop identity \
             {hop_identity}; they must share one key or every route to this peer goes nowhere"
        );
    }
    Ok(())
}

/// Why a browser refuses a mesh with no relay lookup: one string, so a test
/// can match the refusal without copying its text.
pub const BROWSER_NEEDS_RELAY_LOOKUP: &str = "a browser cannot reach a peer in this mesh: it has no UDP, so it needs the relay (`relay` in lookup, and a relay transport on this node)";

/// Why a browser refuses a mesh whose list leaves it no payload path.
pub const BROWSER_HAS_NO_PATH: &str = "a browser cannot carry payload in this mesh: its transport list has neither `webrtc` nor `relay`";

/// The paths this member runs: the mesh's transport list decides which direct
/// paths exist, and a node can only have fewer.
///
/// # Errors
/// A node that can never reach anyone: without UDP, one with no relay (see
/// [`reaches_relay`]). On a browser, also a mesh [`refuse_in_browser`]
/// refuses. Refused here rather than left as a member that links to nobody
/// and says nothing. Whether a reachable node may carry payload in this mesh
/// is the accept gate's call at runtime, not this one's.
fn member_transports(
    lookups: &LookupOpts,
    transports: lookup::TransportOpts,
    policy: &crate_TransportPolicy,
) -> Result<lookup::TransportOpts> {
    let transports = transports.within(policy);
    #[cfg(target_arch = "wasm32")]
    refuse_in_browser(lookups, policy, transports)?;
    anyhow::ensure!(
        transports.udp || reaches_relay(lookups, transports),
        "this node has no UDP, so it needs the relay (`relay` in lookup, and a relay transport on this node)"
    );
    Ok(transports)
}

/// Whether this node can dial a relay: the lookup names one, and the node
/// registers a relay transport. A node without UDP reaches a peer only through
/// the relay, and a data channel's handshake crosses the relay too.
fn reaches_relay(lookups: &LookupOpts, transports: lookup::TransportOpts) -> bool {
    lookups.relay_lookup != RelayChoice::Disabled && transports.relay
}

/// Whether a browser, which has no UDP, can run with these lookups and paths
/// (already narrowed to `policy`).
///
/// # Errors
/// A browser that cannot reach the relay (`reaches_relay`). Or a list that
/// leaves both the data channel and relay payload out: nothing could carry
/// its payload.
///
/// # Examples
///
/// In a browser, a setup that asks for a transport the browser lacks is refused. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::net::TransportOpts;
/// use habilis_network::protocol::TransportPolicy;
/// use habilis_network::protocol::meshes::LookupOpts;
/// use habilis_network::runtime::{SetupError, refuse_in_browser};
///
/// # fn demo(lookups: &LookupOpts, policy: &TransportPolicy, transports: TransportOpts) -> Result<(), SetupError> {
/// refuse_in_browser(lookups, &policy, transports)
/// # }
/// ```
pub fn refuse_in_browser(
    lookups: &LookupOpts,
    policy: &crate_TransportPolicy,
    transports: lookup::TransportOpts,
) -> Result<(), SetupError> {
    refuse_in_browser_checked(lookups, policy, transports).map_err(SetupError::internal)
}

fn refuse_in_browser_checked(
    lookups: &LookupOpts,
    policy: &crate_TransportPolicy,
    transports: lookup::TransportOpts,
) -> Result<()> {
    anyhow::ensure!(
        reaches_relay(lookups, transports),
        BROWSER_NEEDS_RELAY_LOOKUP
    );
    anyhow::ensure!(transports.carry_without_udp(policy), BROWSER_HAS_NO_PATH);
    Ok(())
}

/// The kind-independent build inputs threaded into [`setup_create`] /
/// [`setup_join`]: the loop-shared refs both attach paths need to stand up
/// the endpoint, gossip overlay and rendezvous.
struct SetupBuild<'build> {
    author: &'build Nickname,
    sink: &'build dyn NodeSink,
    max_connections: usize,
    lookups: &'build LookupOpts,
    unicast_acceptor: &'build transport::UnicastAcceptor,
    chunk_acceptor: &'build transport::ChunkAcceptor,
    /// The admission table of the node: the acceptors and the endpoint share it.
    admission: &'build transport::SignalAdmission,
    /// The mesh policy's `multihop`: register the multi-hop transport on the
    /// peer endpoint.
    #[cfg_attr(
        not(feature = "multihop"),
        expect(
            dead_code,
            reason = "accepted and ignored without the `multihop` feature — see `build_member_endpoint`"
        )
    )]
    multihop: bool,
    transports: lookup::TransportOpts,
    /// The caller's ALPN handlers, moved out exactly once by whichever of
    /// create/join runs. Interior mutability because they are boxed trait
    /// objects — not `Clone` — and `SetupBuild` is threaded by reference.
    ///
    /// `Mutex`, not `RefCell`: `RefCell` is not `Sync`, which made `SetupBuild`
    /// not `Send`, which made the whole `setup_mesh` future not `Send` — so a
    /// consumer could not `tokio::spawn` a mesh setup at all (agent-gossip does,
    /// for its directory advertiser and its `api::Session`). Nothing is
    /// contended here and nothing holds the guard across an `.await`; the
    /// `Mutex` is bought purely for the `Sync` it carries.
    protocols: sync::Mutex<CallerProtocols>,
    rung_tx: &'build mpsc::UnboundedSender<lookup::RungDecision>,
    /// The mesh's `transport.relay_transport`, for the accept gates.
    relay_transport: transport::PayloadPath,
}

impl SetupBuild<'_> {
    /// Move the caller's ALPN handlers out, leaving the slot empty. Called
    /// exactly once, by whichever of create/join runs.
    fn take_protocols(&self) -> CallerProtocols {
        mem::take(
            &mut *self
                .protocols
                .lock()
                .expect("nothing panics while holding the protocols lock"),
        )
    }
}

/// The ALPN handlers a caller registers on the mesh's Router.
type CallerProtocols = habilis_network_iroh_transport_util::ProtocolSet;

/// The freshly-assembled mesh handles a [`SetupKind`] arm produces.
struct Assembled {
    mesh_id: MeshId,
    mesh_name: MeshName,
    endpoint: Endpoint,
    router: iroh_Router,
    gossip: net::Gossip,
    topic: api::GossipTopic,
    rdv: RendezvousParams,
    cohost: CoHostPolicy,
    /// The raw mesh password (passworded mesh) — retained so the daemon can
    /// key blob tickets with it. `None` when passwordless.
    mesh_password: Option<Password>,
    /// The Argon2id-stretched mesh key — retained to derive the state/meta/
    /// broadcast content-encryption keys. `None` when passwordless. Wiped on drop.
    mesh_key: Option<SymmetricKey>,
    /// The invite-only creator's mesh (with its in-memory issuer key + root),
    /// retained so `invite` can mint. `Some` only on an invite-only creator.
    mint_mesh: Option<Mesh>,
    /// The multi-hop transport handle when the mesh policy has `multihop`, threaded
    /// into `EventLoopState` so the link-state tick can feed its routing table.
    /// Present with the `multihop` feature; the native underlay builder that fills
    /// it, `build_peer_multihop_with`, is host-only.
    #[cfg(feature = "multihop")]
    multihop: Option<habilis_network_iroh_multihop_transport::MultihopHandle>,
    /// The `WebRTC` leg of the multihop underlay, threaded into `EventLoopState`
    /// for the alive tick that opens its sessions. `None` when multihop is off.
    #[cfg(feature = "multihop")]
    underlay_webrtc: Option<underlay_webrtc::UnderlayWebRtc>,
    /// The members of the mesh that the LAN announces; see `EventLoopConfig::lan_contacts`.
    lan_contacts: Option<mpsc::Receiver<lookup::LanEvent>>,
    /// This peer's `WebRTC` transport handle, threaded into `EventLoopState` so
    /// the session manager can negotiate with peers as it learns of them, and
    /// so a consumer can read its live direct-peer count.
    webrtc: habilis_network_iroh_webrtc_transport::WebRtcHandle,
    /// The negotiation-slot table the Router's signal acceptor was built with.
    /// Threaded on so `EventLoopState` gets the *same* one — the dialing side
    /// and the answering side must share a ceiling, or neither enforces it.
    webrtc_admission: transport::SignalAdmission,
    /// The address book of the member endpoint: the one place its peers' addresses are registered.
    address_book: memory::MemoryLookup,
    /// How far ICE may reach — host-only on a loopback mesh. Derived from the
    /// mesh's own lookups, so it cannot disagree with them.
    webrtc_ice: transport::IceProfile,
    /// The raw topic string (`SetupKind::Topic` only); `None` for create/join.
    topic_string: Option<String>,
    /// The closes of the endpoints that read the busy rungs at setup; the run waits for them at its end.
    prober_closes: Vec<oneshot::Receiver<()>>,
}

/// Accepts a cap on connections that holds at least [`tuning::MIN_MAX_CONNECTIONS`]. A lower
/// number, `0` too, is an error that names the minimum and the value: nothing raises it. Every option
/// set (`Opts`, the C struct, the browser object, a caller's own `SetupParams`) ends in
/// [`setup_mesh`], and an injected endpoint ends in [`InjectedEndpoint::bind`], so these two entries
/// call this one function.
fn check_max_connections(max_connections: usize) -> Result<(), SetupError> {
    if max_connections < tuning::MIN_MAX_CONNECTIONS {
        return Err(SetupError::MaxConnectionsBelowMinimum {
            value: max_connections,
            minimum: tuning::MIN_MAX_CONNECTIONS,
        });
    }
    Ok(())
}

/// # Errors
/// The join target fails to resolve, the password fails to verify, or the
/// endpoint cannot bind.
///
/// # Cancellation
/// The setup has many await points, and dropping its future at any of them drops what it built so far (the endpoint
/// and the router) without a graceful close. Let it end, and then shut the node down, for a clean stop. A drop while
/// the start waits for the run lock leaves no lock and no run counter behind: the worker that waits stops at its
/// next step.
///
/// # Examples
///
/// It sets up a mesh from its kind and its parameters, and it returns the config for the event loop. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::runtime::{EventLoopConfig, SetupError, SetupKind, SetupParams, setup_mesh};
///
/// # async fn demo(kind: SetupKind, params: SetupParams) -> Result<EventLoopConfig, SetupError> {
/// setup_mesh(kind, params).await
/// # }
/// ```
pub async fn setup_mesh(
    kind: SetupKind,
    params: SetupParams,
) -> Result<EventLoopConfig, SetupError> {
    check_max_connections(params.max_connections)?;
    #[cfg(all(unix, feature = "host"))]
    let waited = wait_for_earlier_run(&kind, &params)
        .await
        .map_err(SetupError::of_setup)?;
    #[cfg(not(all(unix, feature = "host")))]
    let waited: Option<Duration> = None;
    // Read before the setup, which takes the kind and the params.
    #[cfg(all(unix, feature = "host"))]
    let path = StartPath::of(&kind, &params).map_err(SetupError::of_setup)?;
    // Before the first write of the start.
    #[cfg(all(unix, feature = "host"))]
    path.check().map_err(SetupError::ForeignFile)?;
    let set_up = async move {
        #[cfg(feature = "host")]
        refuse_twin(&kind, params.runtime_base.as_deref(), &params.author).await?;
        // `Box::pin` keeps the assembly future off the frame of every caller that awaits it, so those
        // callers stay under clippy's `large_futures` threshold. The size depends on the target, so
        // boxing the one await is more robust than shaving fields.
        Box::pin(setup_mesh_inner(kind, params))
            .await
            .map_err(SetupError::of_setup)
    };
    match set_up.await {
        Ok(config) => Ok(config),
        Err(refusal) => {
            #[cfg(all(unix, feature = "host"))]
            let refusal = path.name_replaced_holder(refusal).await;
            Err(match waited {
                Some(waited) => refusal.after_wait(waited),
                None => refusal,
            })
        }
    }
}

/// The log line of a start that waits for an earlier run of its member.
#[cfg(all(unix, feature = "host"))]
const EARLIER_RUN_WAIT: &str = "waits for the earlier daemon on this state file to end";

/// The pause between 2 looks for an earlier run.
#[cfg(all(unix, feature = "host"))]
const EARLIER_RUN_CHECK: Duration = Duration::from_millis(100);

/// Waits while an earlier run of this member ends, [`tuning::earlier_run_wait`] at the most: an agent that exits
/// and starts again at once meets the daemon of its old run while that daemon ends. The wait refuses nothing: the
/// step that meets a run that is still there refuses it.
#[cfg(all(unix, feature = "host"))]
async fn wait_for_earlier_run(kind: &SetupKind, params: &SetupParams) -> Result<Option<Duration>> {
    let path = StartPath::of(kind, params)?;
    let gone = async {
        let mut said = false;
        while let Some(held) = path.earlier_run_that_ends().await {
            if !said {
                said = true;
                tracing::warn!(target: "habilis_network::lifecycle", ?held, "{EARLIER_RUN_WAIT}");
                params.sink.emit(NodeEvent::WaitsForEarlierRun { held });
            }
            time::sleep(EARLIER_RUN_CHECK).await;
        }
    };
    let bound = tuning::earlier_run_wait();
    let stays = time::timeout(bound, gone).await.is_err();
    Ok(stays.then_some(bound))
}

/// What a start looks at to find the run that holds its path.
#[cfg(all(unix, feature = "host"))]
struct StartPath {
    base: Option<PathBuf>,
    mesh: Option<MeshId>,
    author: Nickname,
    state: Option<PathBuf>,
}

#[cfg(all(unix, feature = "host"))]
impl StartPath {
    fn of(kind: &SetupKind, params: &SetupParams) -> Result<Self> {
        let state = early_keys_state_path(
            kind,
            params.state_file.as_deref(),
            params.runtime_base.as_deref(),
            params.keys_in_default_state,
            &params.author,
        )?;
        Ok(Self {
            base: params.runtime_base.clone(),
            mesh: known_mesh_id(kind),
            author: params.author.clone(),
            state,
        })
    }

    /// The check of each file that the run writes or removes at its state path. A run with no path of its keys can
    /// still write a readiness file at the default state path of its mesh, and remove the files beside it.
    fn check(&self) -> Result<(), ForeignFile> {
        let default_path = || {
            let (base, mesh) = self.base.as_deref().zip(self.mesh.as_ref())?;
            Some(default_state_path(base, mesh, &self.author))
        };
        let state = self.state.clone().or_else(default_path);
        state.map_or(Ok(()), |state| check_state_path(&state))
    }

    /// What holds the path, with the line of the key lock of the holder: the key lock of the state path of the start,
    /// or else of the state path that the daemon of its nickname names. The lock can be free again when this reads it:
    /// a run lets go of the key lock and of the daemon lock one after the other.
    async fn holder(&self) -> Option<(HeldByEarlierRun, Option<KeyLine>)> {
        use super::registry;
        use crate::transport::ipc;
        let state = self.state.as_deref();
        if let Some(state) = state
            && held_by(&key_lock_path(state), key_holder).is_some()
        {
            return Some((HeldByEarlierRun::StateFile, line_of_state(state)));
        }
        let (base, mesh) = self.base.as_deref().zip(self.mesh.as_ref())?;
        let lock = registry::daemon_lock_path(base, mesh, &self.author);
        let record = held_by(&lock, live_record);
        if record.is_none() && !ipc::daemon_answers(base, mesh, &self.author).await {
            return None;
        }
        let of_holder = record.map(|record| record.state_file);
        let state = of_holder.as_deref().or(state);
        Some((HeldByEarlierRun::Nickname, state.and_then(line_of_state)))
    }

    /// What an earlier run of the member holds, when that run ends: it said so in its key lock, or the owner that the
    /// line names does not run. Each other run stays, and the setup refuses a twin of it at once.
    async fn earlier_run_that_ends(&self) -> Option<HeldByEarlierRun> {
        let (held, line) = self.holder().await?;
        line.is_some_and(|holder| holder.ends || holder.owner.is_some_and(Owner::lost))
            .then_some(held)
    }

    /// `refusal`, or that a replaced run holds the path, when the refusal is about the holder and its line says so.
    async fn name_replaced_holder(&self, refusal: SetupError) -> SetupError {
        if !refusal.names_a_holder() {
            return refusal;
        }
        let line = self.holder().await.and_then(|(_, line)| line);
        match line.filter(|holder| holder.replaced) {
            Some(holder) => SetupError::HolderReplaced { holder: holder.pid },
            None => refusal,
        }
    }
}

/// The line of the key lock of `state`.
#[cfg(all(unix, feature = "host"))]
fn line_of_state(state: &Path) -> Option<KeyLine> {
    use super::registry;
    let lock = registry::open_existing(&key_lock_path(state)).ok()?;
    key_line(&lock)
}

/// The holder that the record of the lock file at `lock_path` names, while the lock is held.
#[cfg(all(unix, feature = "host"))]
fn held_by<Holder>(lock_path: &Path, holder: fn(&File) -> Option<Holder>) -> Option<Holder> {
    use super::registry;
    use std::fs::TryLockError;
    let file = registry::open_existing(lock_path).ok()?;
    let holder = holder(&file)?;
    matches!(file.try_lock(), Err(TryLockError::WouldBlock)).then_some(holder)
}

/// Refuses a start of a nickname on a mesh while a daemon of that pair answers on its control socket in the runtime
/// base. It runs before the start writes a file: the member key lock, the daemon lock and the socket come after. A new
/// mesh has a random id, so no daemon serves it yet. A run can bind the socket after this probe, while the start waits
/// for the locks folder, so the start probes again under the hold of that folder ([`hold_daemon_lock`]).
#[cfg(feature = "host")]
async fn refuse_twin(
    kind: &SetupKind,
    runtime_base: Option<&Path>,
    author: &Nickname,
) -> Result<(), SetupError> {
    let (Some(base), SetupKind::Join { mesh, .. } | SetupKind::Topic { mesh, .. }) =
        (runtime_base, kind)
    else {
        return Ok(());
    };
    let id =
        MeshId::try_new(&mesh.to_string()).expect("Mesh::to_string always produces a valid MeshId");
    refuse_answering_socket(base, &id, author).await
}

/// The mesh config the setup runs with. Create mints it from the caller's choices; join decodes
/// it from the id, so one source of truth either way.
fn validated_mesh_config(kind: &SetupKind) -> Result<&MeshConfig> {
    let mesh_config = match kind {
        SetupKind::Create { config, .. } => config,
        SetupKind::Join { mesh, .. } | SetupKind::Topic { mesh, .. } => mesh.config(),
    };
    // Decode already validated a joined id; a minted config has had no check
    // yet, and an invalid one would produce an id every joiner rejects.
    mesh_config.validate()?;
    Ok(mesh_config)
}

/// The identity of this member, kept across restarts. Its seed lives in `<state>.key`, mode 0600.
/// A key file that is empty or all zeros is replaced, with a warning. A file that holds anything else that no run
/// wrote is an error. No state file means a new key.
#[cfg(all(unix, feature = "host"))]
fn load_or_create_identity(state: Option<&Path>) -> Result<identity::Identity> {
    use std::io::Read as _;
    let Some(state) = state else {
        return Ok(identity::Identity::generate());
    };
    let key_path = key_path(state);
    let mut reading = OpenOptions::new();
    reading.read(true);
    match open_trusted_key_file(&key_path, &mut reading) {
        Ok(mut file) => {
            // The file holds the raw seed of this member, so both buffers that touch it wipe
            // themselves: a plain `Vec` leaves the seed in freed heap pages for the life of the
            // process.
            let mut bytes: Zeroizing<Vec<u8>> = Zeroizing::new(Vec::new());
            file.read_to_end(&mut bytes)?;
            let seed: Option<Zeroizing<[u8; 32]>> = KeyFile::parse(&bytes)
                .and_then(|parsed| <[u8; 32]>::try_from(parsed.seed).ok())
                .map(Zeroizing::new);
            if let Some(seed) = seed {
                return Ok(identity::Identity::from_seed(&seed));
            }
            if bytes.iter().any(|byte| *byte != 0) {
                return Err(SetupError::ForeignFile(ForeignFile::unrecognized(&key_path)).into());
            }
            tracing::warn!(target: "habilis_network::lifecycle", "identity key file holds no key; a new key replaces it");
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => anyhow::bail!(
            "the member key file {} is not trusted: {error}; remove it to make a new member key",
            key_path.display()
        ),
    }
    let identity = identity::Identity::generate();
    write_key_file(&key_path, identity.seed().as_slice())?;
    Ok(identity)
}

/// Open the key file with `options`, without following a link, and check the OPEN file: a regular file, owned by
/// this user, that group and others cannot access (the mode that `write_key_file` makes). Its seed becomes the
/// identity of this member, so a file that another user planted is not used. The checks are on the descriptor, not
/// on the path, so a link or a file that is put at the path between a check and the open cannot slip through. A
/// missing file is `NotFound`; a file that fails a check is `PermissionDenied`.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn open_trusted_key_file(
    key_path: &Path,
    options: &mut OpenOptions,
) -> io::Result<File> {
    use rustix::io::Errno;
    use rustix::process::geteuid;
    use std::io::{Error, ErrorKind};
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
    let file: File = options
        .custom_flags(no_link_flags())
        .open(key_path)
        .map_err(|error| {
            if error.raw_os_error() == Some(Errno::LOOP.raw_os_error()) {
                Error::new(ErrorKind::PermissionDenied, "it is a link")
            } else {
                error
            }
        })?;
    let meta = file.metadata()?;
    let refused: Option<&str> = if !meta.file_type().is_file() {
        Some("it is not a regular file")
    } else if meta.uid() != geteuid().as_raw() {
        Some("another user owns it")
    } else if meta.permissions().mode() & 0o077 != 0 {
        Some("group or others can access it")
    } else {
        None
    };
    match refused {
        Some(why) => Err(Error::new(ErrorKind::PermissionDenied, why)),
        None => Ok(file),
    }
}

/// The flags for every file that the member key, the run counter and the lock keep in the state folder: no
/// link is followed, so a link that is planted at the path cannot make a start lock, write or cut the file
/// that it points to. `NONBLOCK`: an open of a FIFO with no peer waits for one, and a regular file ignores the
/// flag.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn no_link_flags() -> i32 {
    use rustix::fs::OFlags;
    i32::try_from((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits()).unwrap_or(0)
}

/// Write the member key file ([`KeyFile`]) for `seed`. The file is private to the user.
#[cfg(all(unix, feature = "host"))]
fn write_key_file(key_path: &Path, seed: &[u8]) -> Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    // The last run that the file names stays: a new key does not take the count back.
    let last_run = last_recorded_run_in(key_path);
    // No truncate at the open: a file that fails the checks is not touched, and one that passes is cut after.
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(false).mode(0o600);
    let mut file = open_trusted_key_file(key_path, &mut options)?;
    file.set_len(0)?;
    let contents = KeyFile { seed, last_run };
    file.write_all(&contents.encode())?;
    Ok(())
}

/// The run number of this start, kept in `<state>.run`: see [`run_after`]. A counter file that is lost or
/// unreadable counts from the last run that the key file names. No state file means run 1. A release that
/// counts by 1 has lower numbers, so a copy on it loses against a copy that reads the clock.
#[cfg(all(unix, feature = "host"))]
fn next_run(
    state: Option<&Path>,
    member_known: bool,
    cancel: &AtomicBool,
    clock: Option<u64>,
) -> Result<u64> {
    use std::io::ErrorKind;
    let Some(state) = state else {
        return Ok(1);
    };
    let run_path = run_path(state);
    // The read of the counter and the write of the next one are one step: two starts of one state path
    // would otherwise read one count and publish one run. The lock is on a file of its own, because the
    // counter file is replaced by a rename; it is held until `run_lock` drops at the end of the call.
    let run_lock = lock_run_counter(state, cancel)?;
    let last = match read_run_file(&run_path) {
        Ok(bytes) => match parse_run(&bytes) {
            Some(last) => last,
            None => run_without_counter(state),
        },
        // No counter, but a member key from an earlier start: the counter was deleted.
        Err(error) if error.kind() == ErrorKind::NotFound && member_known => {
            run_without_counter(state)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => 0,
        Err(_) => run_without_counter(state),
    };
    let run = run_after(last, clock);
    write_run(state, run)?;
    record_last_run(state, run);
    drop(run_lock);
    Ok(run)
}

/// The run of a start whose last known run is `last`: the microseconds of the wall clock, or `last + 1` when the
/// clock is not past it. So the later start has the higher number, also when 2 computers start from 1 copy of the
/// state files, and a clock that went back does not make a newer run look older. A clock that a run cannot hold
/// counts as no clock.
#[cfg(all(unix, feature = "host"))]
fn run_after(last: u64, clock: Option<u64>) -> u64 {
    let next = JsUint::saturating(last.saturating_add(1)).get();
    let clock = clock.and_then(JsUint::new);
    clock.map_or(next, |clock| next.max(clock.get()))
}

/// The bytes of the run counter file, read like the key file: no link is followed, a file that is not a regular
/// file is refused, and at most 16 bytes are read (the counter is 8 bytes, and a file of another length is not a
/// counter).
#[cfg(all(unix, feature = "host"))]
fn read_run_file(path: &Path) -> io::Result<Vec<u8>> {
    use std::io::{Error, ErrorKind, Read as _};
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(no_link_flags());
    let file = options.open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "it is not a regular file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(16).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Keep `run` in the member key file too, at bytes 40 to 48 (see [`KeyFile`]), as the second
/// record of the counter. A start that loses the counter file a second time, after the clock went back, reads it
/// there. A key file that is too short to hold it is left as it is.
///
/// It does not read the bytes that the file holds. Each caller is a run whose load of the member key took the file.
#[cfg(all(unix, feature = "host"))]
fn record_last_run(state: &Path, run: u64) {
    use std::io::ErrorKind;
    use std::os::unix::fs::FileExt as _;
    let mut writing = OpenOptions::new();
    writing.write(true);
    let opened = open_trusted_key_file(&key_path(state), &mut writing);
    let file = match opened {
        Ok(file) => file,
        // No key file, no second record: a state path with no member key keeps the one counter file.
        Err(error) if error.kind() == ErrorKind::NotFound => return,
        Err(error) => {
            tracing::warn!(target: "habilis_network::lifecycle", %error, "the last run could not be recorded in the key file");
            return;
        }
    };
    if let Err(error) = file.write_all_at(&run.to_le_bytes(), u64::try_from(RUN_AT).unwrap_or(40)) {
        tracing::warn!(target: "habilis_network::lifecycle", %error, "the last run could not be recorded in the key file");
    }
}

/// Keep `seen`, the run of a newer session of our member, as the count of `state`: the next start on this state
/// path counts from it, so it is the newest run and it takes the member back. A count that is higher stays.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn keep_seen_run(state: &Path, seen: u64) -> Result<()> {
    let run_lock = lock_run_counter(state, &AtomicBool::new(false))?;
    let kept = read_run_file(&run_path(state))
        .ok()
        .and_then(|bytes| parse_run(&bytes))
        .unwrap_or(0);
    if seen > kept {
        write_run(state, seen)?;
        record_last_run(state, seen);
    }
    drop(run_lock);
    Ok(())
}

/// The last run that the member key file of `state` names, if it names one.
#[cfg(all(unix, feature = "host"))]
fn last_recorded_run(state: &Path) -> Option<u64> {
    last_recorded_run_in(&key_path(state))
}

/// The last run that the key file at `key_path` names, if it names one.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn last_recorded_run_in(key_path: &Path) -> Option<u64> {
    use std::os::unix::fs::FileExt as _;
    let mut reading = OpenOptions::new();
    reading.read(true);
    let file = open_trusted_key_file(key_path, &mut reading).ok()?;
    // Only the 8 bytes of the counter are read: the seed in the first 32 bytes never enters this process's
    // heap through a buffer that is not wiped.
    let mut counter = [0u8; 8];
    file.read_exact_at(&mut counter, u64::try_from(RUN_AT).ok()?)
        .ok()?;
    parse_run(&counter)
}

/// Take the exclusive lock on `<state>.key.lock` and keep it as long as the returned file lives, so two
/// live starts of one state path cannot be one member: the second would read the same member key and take
/// the next run, and a peer would drop the first as an older run of that member. The try is one and does not
/// wait: a start that meets a held lock fails at once, names the pid of the holder (from the line that the
/// holder wrote into the lock file), and names the way out. A start that cannot write that line fails, as the
/// record of the daemon lock does. A restart after a leave meets no
/// holder, because the leave waits for the daemon to end (the daemon lock). It is an OS lock on the descriptor, so
/// it goes with the process, and a crash frees the key. The file is opened close-on-exec (the default of Rust), and
/// the [`KeyLock`] unlocks when it drops, so a child of the daemon does not keep the lock after the daemon is gone,
/// not even between its fork and its exec, when it holds a copy of the descriptor. No state path means no key to
/// keep. A file system that has no file locks cannot start a daemon with a member key: the error names the lock file.
#[cfg(all(unix, feature = "host"))]
// the lock is shared with every clone of the keys, and the last one to drop frees it
fn hold_member_key(state: Option<&Path>) -> Result<Option<sync::Arc<KeyLock>>> {
    let Some(state) = state else {
        return Ok(None);
    };
    // Nothing makes the folder of a state file: a missing one is the caller's to make, and the error says so.
    let folder: Option<&Path> = state
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty());
    if let Some(folder) = folder.filter(|folder| !folder.is_dir()) {
        anyhow::bail!(
            "the folder of the state file does not exist: {}",
            folder.display()
        );
    }
    match take_key_lock(&key_lock_path(state))? {
        // shared with every clone of the keys: the lock goes when the last one drops
        LockTry::Taken(lock) => Ok(Some(sync::Arc::new(KeyLock::new(lock)))),
        LockTry::Held { holder } => Err(key_held_error(state, holder)),
    }
}

/// Write the pid and the start of this process into the key lock file, which this process holds, so a start
/// that meets the lock can name the holder. One truncate and one write under the lock: the file is never
/// replaced, as a new file would not carry the lock. A start that the system cannot read leaves the file
/// empty, and the refusal then says `unknown`.
#[cfg(all(unix, feature = "host"))]
fn record_key_holder(lock: &mut File) -> Result<()> {
    use std::io::Write as _;
    lock.set_len(0)?;
    if let Some(line) = own_line() {
        lock.write_all(line.text().as_bytes())?;
    }
    Ok(())
}

/// The pid of the live process that holds the key lock `lock`, if the lock file names one.
#[cfg(all(unix, feature = "host"))]
fn key_holder(lock: &File) -> Option<u32> {
    key_line(lock).map(|holder| holder.pid)
}

/// What the line of a key lock says of its holder. It is the 1 record of the holder that a start reads.
#[cfg(all(unix, feature = "host"))]
#[derive(Debug, Clone, Copy)]
struct KeyLine {
    pid: u32,
    start: u64,
    /// The process that the run lives for, see [`say_holder_owner`].
    owner: Option<Owner>,
    /// A newer run of the member replaced the run, see [`say_holder_replaced`].
    replaced: bool,
    /// The run said that it ends, see [`say_holder_ends`].
    ends: bool,
}

/// The most bytes of a key lock that a start reads.
#[cfg(all(unix, feature = "host"))]
pub(super) const KEY_LINE_BOUND: usize = 128;

/// Whether `bytes` are what a run keeps in a key lock: the line of its holder.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn is_key_lock(bytes: &[u8]) -> bool {
    str::from_utf8(bytes)
        .ok()
        .and_then(KeyLine::parse)
        .is_some()
}

/// The word before the pid and the start of the owner of a holder.
#[cfg(all(unix, feature = "host"))]
const HOLDER_OWNER: &str = "owner";

/// The word of the line of a holder that a newer run of its member replaced.
#[cfg(all(unix, feature = "host"))]
const HOLDER_REPLACED: &str = "replaced";

/// The word of the line of a holder that ends.
#[cfg(all(unix, feature = "host"))]
const HOLDER_ENDS: &str = "ends";

#[cfg(all(unix, feature = "host"))]
impl KeyLine {
    /// The line `<pid> <start>[ owner <pid> <start>][ replaced][ ends]`. An older release writes and reads the first 2 words
    /// only, so a word that this reader does not know says nothing.
    fn parse(text: &str) -> Option<Self> {
        let mut words = text.split_whitespace();
        let pid: u32 = words.next()?.parse().ok()?;
        let start: u64 = words.next()?.parse().ok()?;
        let mut line = Self {
            pid,
            start,
            owner: None,
            replaced: false,
            ends: false,
        };
        while let Some(word) = words.next() {
            match word {
                HOLDER_OWNER => {
                    let owner_pid: u32 = words.next()?.parse().ok()?;
                    let owner_start: u64 = words.next()?.parse().ok()?;
                    line.owner = Some(Owner::recorded(owner_pid, owner_start));
                }
                HOLDER_REPLACED => line.replaced = true,
                HOLDER_ENDS => line.ends = true,
                _ => {}
            }
        }
        Some(line)
    }

    fn text(self) -> String {
        let Self {
            pid,
            start,
            owner,
            replaced,
            ends,
        } = self;
        let owner = owner.map_or_else(String::new, |owner| {
            format!(" {HOLDER_OWNER} {} {}", owner.pid(), owner.start())
        });
        let replaced = if replaced {
            format!(" {HOLDER_REPLACED}")
        } else {
            String::new()
        };
        let ends = if ends {
            format!(" {HOLDER_ENDS}")
        } else {
            String::new()
        };
        format!("{pid} {start}{owner}{replaced}{ends}\n")
    }
}

/// The line of this process with nothing said yet, or none where the system cannot read its own start.
#[cfg(all(unix, feature = "host"))]
fn own_line() -> Option<KeyLine> {
    use crate::util::process;
    use crate::util::process_start::ProcessStart;
    use std::process as std_process;
    let pid = std_process::id();
    match process::start_of(pid) {
        ProcessStart::Live(start) => Some(KeyLine {
            pid,
            start,
            owner: None,
            replaced: false,
            ends: false,
        }),
        ProcessStart::Gone | ProcessStart::Unknown(_) => None,
    }
}

/// Add to the line of the key lock `lock`, which this process holds. The new line only adds to the old one and no
/// cut comes first, so a reader never finds the file empty.
#[cfg(all(unix, feature = "host"))]
fn say_of_holder(lock: &File, say: impl FnOnce(&mut KeyLine)) -> io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    let Some(mut line) = key_line(lock).or_else(own_line) else {
        return Ok(());
    };
    say(&mut line);
    lock.write_all_at(line.text().as_bytes(), 0)
}

/// Say in the key lock `lock`, which this process holds, that its run ends, so that a start that meets the run waits
/// for it and is not refused.
///
/// # Errors
/// The line cannot be written.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn say_holder_ends(lock: &File) -> io::Result<()> {
    say_of_holder(lock, |line| line.ends = true)
}

/// Say in the key lock `lock`, which this process holds, that a newer run of the member replaced its run, so that a
/// start that meets the run does not tell its user to use it.
///
/// # Errors
/// The line cannot be written.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn say_holder_replaced(lock: &File) -> io::Result<()> {
    say_of_holder(lock, |line| line.replaced = true)
}

/// Name in the key lock `lock`, which this process holds, the process that its run lives for, so that a start that
/// meets the run after that process went waits for it.
///
/// # Errors
/// The line cannot be written.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn say_holder_owner(lock: &File, owner: Owner) -> io::Result<()> {
    say_of_holder(lock, |line| line.owner = Some(owner))
}

/// The line of the key lock `lock`. It is read from the checked handle of the lock file, so no second open goes
/// round the checks of [`open_lock`]. The file keeps the line of an earlier holder until the next holder writes its
/// own, so the line counts only when a process with its pid runs with the recorded start.
#[cfg(all(unix, feature = "host"))]
fn key_line(lock: &File) -> Option<KeyLine> {
    use crate::util::process;
    use crate::util::process_start::ProcessStart;
    use std::os::unix::fs::FileExt as _;
    let mut bytes = [0u8; KEY_LINE_BOUND];
    let count = lock.read_at(&mut bytes, 0).unwrap_or(0);
    let read: &[u8] = bytes.get(..count).unwrap_or_default();
    let line = KeyLine::parse(str::from_utf8(read).unwrap_or_default())?;
    match process::start_of(line.pid) {
        ProcessStart::Live(running) if running == line.start => Some(line),
        ProcessStart::Live(_) | ProcessStart::Gone | ProcessStart::Unknown(_) => None,
    }
}

/// What is wrong with a state folder of this `mode`, owned by user `owner`, for the user `effective_user` who
/// starts the node. The member key, the run counter and the lock live in that folder. A user who can write it
/// can unlink or rename them while they are held: a second start then reads the same member key at a higher
/// run, and peers replace the first session. That user is the owner of the folder when it is not the user who
/// starts the node (root excepted), and anyone who can write it through its group or as an other (unless the
/// sticky bit, as on `/tmp`, stops other users from unlinking or renaming files that they do not own). A folder
/// that only the group can write is refused too: a trusted group cannot be known (the members of a group come
/// from several sources, and the primary group of a user is not in the list), and there is no setting for it.
#[cfg(all(unix, feature = "host"))]
fn state_folder_problem(mode: u32, owner: u32, effective_user: u32) -> Option<&'static str> {
    // The owner of a folder can unlink or rename any file in it, sticky bit or not. Root owns `/tmp` and can
    // do that to any file anyway.
    if owner != effective_user && owner != 0 {
        return Some("is owned by another user");
    }
    if mode & 0o022 != 0 && mode & 0o1000 == 0 {
        return Some(
            "can be written by other users (its group or the others) and has no sticky bit",
        );
    }
    None
}

/// Refuse a state folder that [`state_folder_problem`] names. A folder that cannot be read is left to the open
/// of the lock file, which names it.
#[cfg(all(unix, feature = "host"))]
fn refuse_shared_state_folder(state: &Path) -> Result<()> {
    use rustix::process::geteuid;
    use std::fs;
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
    let parent: Option<&Path> = state.parent();
    let named: Option<&Path> = parent.filter(|folder| !folder.as_os_str().is_empty());
    let folder: &Path = named.unwrap_or_else(|| Path::new("."));
    let Ok(meta) = fs::metadata(folder) else {
        return Ok(());
    };
    let mode = meta.permissions().mode();
    if let Some(problem) = state_folder_problem(mode, meta.uid(), geteuid().as_raw()) {
        anyhow::bail!(
            "the state folder {folder} {problem}, so another user could remove the member key or its lock: use a --state-file in a private folder of this user (`chmod go-w {folder}` closes the group-write and the other-write case)",
            folder = folder.display()
        );
    }
    Ok(())
}

/// What is wrong with a lock file that was opened: a lock file must be a regular file that the user who starts
/// the node owns. In a sticky folder (`/tmp` style) another user can create the name first. The file is theirs
/// then: they can unlink or replace it while we hold the lock, so a second start locks another file, or they can
/// hold the lock themselves. Root is not accepted: nobody else should own a lock file of this user.
#[cfg(all(unix, feature = "host"))]
fn lock_file_problem(is_regular: bool, owner: u32, effective_user: u32) -> Option<&'static str> {
    if !is_regular {
        return Some("is not a regular file");
    }
    if owner != effective_user {
        return Some("is owned by another user");
    }
    None
}

/// Refuse a lock file that [`lock_file_problem`] names. The check is on the opened file (`fstat` on the
/// descriptor), so a file that is put at the path between a check and the open cannot slip in.
#[cfg(all(unix, feature = "host"))]
fn refuse_foreign_lock_file(lock: &File, path: &Path) -> Result<()> {
    use anyhow::Context as _;
    use rustix::process::geteuid;
    use std::fs::Metadata;
    use std::os::unix::fs::MetadataExt as _;
    let meta: Metadata = lock
        .metadata()
        .with_context(|| format!("the lock file {} cannot be read", path.display()))?;
    let is_regular: bool = meta.file_type().is_file();
    let problem: Option<&str> = lock_file_problem(is_regular, meta.uid(), geteuid().as_raw());
    if let Some(problem) = problem {
        anyhow::bail!(
            "the lock file {path} {problem}, so it cannot keep two starts apart: remove it if no daemon runs, or use a --state-file in a private folder of this user",
            path = path.display()
        );
    }
    Ok(())
}

/// The lock of the member key of the state file `state`.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn key_lock_path(state: &Path) -> PathBuf {
    state.with_extension("key.lock")
}

/// The member key file of the state file `state`: the seed and the last run.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn key_path(state: &Path) -> PathBuf {
    state.with_extension("key")
}

/// The run counter of the state file `state`.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn run_path(state: &Path) -> PathBuf {
    state.with_extension("run")
}

/// The file that a write of the run counter of `state` is made in, before it takes the place of the counter.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn run_tmp_path(state: &Path) -> PathBuf {
    state.with_extension("run.tmp")
}

/// The lock of the run counter of the state file `state`, held for the one step that allocates a run.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn run_lock_path(state: &Path) -> PathBuf {
    state.with_extension("run.lock")
}

/// Open the lock file at `lock_path`, mode 0600.
#[cfg(all(unix, feature = "host"))]
fn open_lock(lock_path: &Path) -> Result<File> {
    use anyhow::Context as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    refuse_shared_state_folder(lock_path)?;
    let mut options = OpenOptions::new();
    // Read access: the key lock reads the line of its holder from this handle.
    options.read(true).write(true);
    options.create(true).truncate(false).mode(0o600);
    let lock: File = options
        .custom_flags(no_link_flags())
        .open(lock_path)
        .with_context(|| format!("the lock file {} cannot be opened", lock_path.display()))?;
    refuse_foreign_lock_file(&lock, lock_path)?;
    Ok(lock)
}

/// One try at the lock: true when it is taken, false when another holder has it.
#[cfg(all(unix, feature = "host"))]
fn try_lock(lock: &File, lock_path: &Path) -> Result<bool> {
    use std::fs::TryLockError;
    match lock.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(error)) => Err(anyhow::Error::from(error).context(format!(
            "the lock file {} cannot be locked: the file system may not support file locks, and a daemon with a member key cannot start there",
            lock_path.display()
        ))),
    }
}

/// Take the lock of the one live daemon of a nickname on a mesh in a runtime base, and write the record of the
/// daemon into the lock file (see [`registry`](super::registry)). The run takes it before it creates its state
/// file or binds its socket, and holds it to its end. The chunk folder, the control socket and the tracing log are
/// named by the mesh and the nickname alone, so two daemons of one pair, with two state files, would clear the files
/// of each other; a lock on the state file does not keep them apart, as each has its own. The lock file stays in the
/// locks folder when the run ends, and nothing removes it: a lock file that is removed leaves a race between a start
/// that holds the old file and a start that makes a new one. A cleaner of old temp files can still delete it under a live daemon: the state refresh then takes the lock again on a new file ([`KeepFresh`](super::keep_fresh::KeepFresh)). An OS lock on the descriptor goes with the process, and
/// the [`DaemonLock`] unlocks when it drops, so a child of the daemon does not keep it. The try of the lock is one and
/// does not wait: a start that meets a held lock fails at once and names the holder. The wait for the locks folder
/// before it, up to [`LOCKS_FOLDER_CAP`], sleeps on the runtime: a caller that drops the start takes no lock and
/// writes no record. A restart after a leave meets no holder,
/// because the leave waits for the daemon to end ([`wait_daemon_lock`](super::registry)). `state_file` is the state
/// file of the run, or `None` for a run with no state file of its own: the record then names the default state path of
/// the pair. No runtime base means no files to protect.
/// # Errors
/// The folder or the lock file cannot be used, the start of this process cannot be read, another daemon holds the
/// lock or answers on its control socket, or another start or run holds the locks folder for the whole wait
/// ([`SetupError::LocksFolderHeld`]).
#[cfg(all(unix, feature = "host"))]
pub(crate) async fn hold_daemon_lock(
    base: Option<&Path>,
    mesh: &MeshId,
    author: &Nickname,
    state_file: Option<&Path>,
) -> Result<Option<DaemonLock>> {
    let Some(claim) = daemon_claim(base, mesh, author, state_file)? else {
        return Ok(None);
    };
    let held = locks_folder_of_start(&claim).await?;
    refuse_answering_socket(&claim.base, mesh, author).await?;
    lock_of_start(claim, &held, mesh, author)
}

/// Refuses a start of a nickname on a mesh while a daemon of that pair answers on its control socket in the runtime
/// base. The daemon lock keeps two starts apart while its file lives, and a cleaner of old temp files can delete that
/// file under a live daemon; the socket stays. [`hold_daemon_lock`] calls it under the hold of the locks folder: a run
/// binds its socket while it holds that folder, so a socket that a run bound while the start waited answers there.
///
/// Limits: a daemon of an in-process driver binds no socket, so this probe does not see it, and only its lock file
/// keeps a twin out. The state refresh binds a deleted socket again, and that refresh runs on a timer whose clock
/// stops while the machine sleeps: in the first seconds after a wake, a deleted socket can still be absent.
#[cfg(feature = "host")]
async fn refuse_answering_socket(
    base: &Path,
    mesh: &MeshId,
    author: &Nickname,
) -> Result<(), SetupError> {
    use crate::transport::ipc;
    if ipc::daemon_answers(base, mesh, author).await {
        return Err(SetupError::DaemonRuns {
            mesh: mesh.clone(),
            nickname: author.clone(),
            holder: DaemonHolder::Socket,
            waited: None,
        });
    }
    Ok(())
}

/// The locks folder for a start, within [`LOCKS_FOLDER_CAP`].
/// # Errors
/// The folder cannot be used, or another start or run holds it for the whole wait
/// ([`SetupError::LocksFolderHeld`]).
#[cfg(all(unix, feature = "host"))]
async fn locks_folder_of_start(claim: &super::daemon_lock::DaemonClaim) -> Result<LocksFolder> {
    let Some(held) = hold_locks_folder(claim, LOCKS_FOLDER_CAP).await? else {
        return Err(anyhow::Error::from(SetupError::LocksFolderHeld {
            folder: locks_folder_of(claim)?.to_path_buf(),
            waited: LOCKS_FOLDER_CAP,
        }));
    };
    Ok(held)
}

/// The locks folder for the run of a setup that holds `lock`, once the path still names its lock file. The run holds
/// it while it makes its shared files and binds its socket, so a twin start cannot take a new lock file at the path
/// between the check and those steps. Later, the refresh of the run keeps the lock file at its path.
/// # Errors
/// As [`hold_daemon_lock`] for the folder, and [`lost_lock`] when the path no longer names the lock file.
#[cfg(all(unix, feature = "host"))]
pub(crate) async fn hold_run_start(
    lock: &DaemonLock,
    mesh: &MeshId,
    author: &Nickname,
) -> Result<LocksFolder> {
    let claim = lock.claim();
    let held = locks_folder_of_start(claim).await?;
    if super::keep_fresh::moved_away(lock.file(), &claim.lock_path) {
        return Err(anyhow::Error::from(lost_lock(
            mesh,
            author,
            &claim.lock_path,
        )));
    }
    Ok(held)
}

/// [`hold_daemon_lock`] that tries the locks folder once, for a test that holds no runtime.
/// # Errors
/// As [`hold_daemon_lock`], and an error when another holds the locks folder.
#[cfg(all(test, unix, feature = "host"))]
pub(crate) fn hold_daemon_lock_now(
    base: Option<&Path>,
    mesh: &MeshId,
    author: &Nickname,
    state_file: Option<&Path>,
) -> Result<Option<DaemonLock>> {
    use anyhow::Context as _;
    let Some(claim) = daemon_claim(base, mesh, author, state_file)? else {
        return Ok(None);
    };
    let held = try_hold_locks_folder(&claim)?.context("another holds the locks folder")?;
    lock_of_start(claim, &held, mesh, author)
}

/// The daemon lock of `claim` for a start that holds the locks folder, or the refusal of a daemon that holds it.
#[cfg(all(unix, feature = "host"))]
fn lock_of_start(
    claim: super::daemon_lock::DaemonClaim,
    held: &LocksFolder,
    mesh: &MeshId,
    author: &Nickname,
) -> Result<Option<DaemonLock>> {
    match take_daemon_lock_in(&claim, held)? {
        LockTry::Taken(file) => Ok(Some(DaemonLock::new(file, claim))),
        LockTry::Held { holder } => Err(anyhow::Error::from(SetupError::DaemonRuns {
            waited: None,
            mesh: mesh.clone(),
            nickname: author.clone(),
            holder: holder.map_or(DaemonHolder::Lock(claim.lock_path), DaemonHolder::Process),
        })),
    }
}

/// The claim of the daemon lock of a nickname on a mesh in a runtime base: the lock path and the record of this
/// process. No runtime base means no files to protect.
/// # Errors
/// The start of this process cannot be read, or the state path cannot be made absolute.
#[cfg(all(unix, feature = "host"))]
fn daemon_claim(
    base: Option<&Path>,
    mesh: &MeshId,
    author: &Nickname,
    state_file: Option<&Path>,
) -> Result<Option<super::daemon_lock::DaemonClaim>> {
    use super::daemon_lock::DaemonClaim;
    use super::registry::{self, DaemonRecord};
    use crate::util::process;
    use crate::util::process_start::ProcessStart;
    use std::{path, process as std_process};
    let Some(base) = base else {
        return Ok(None);
    };
    let pid = std_process::id();
    let ProcessStart::Live(start) = process::start_of(pid) else {
        anyhow::bail!("the start of this process (pid {pid}) could not be read");
    };
    let Some(start) = JsUint::new(start) else {
        anyhow::bail!(
            "the start of this process (pid {pid}) is above 2^53 - 1, which the record cannot hold"
        );
    };
    let state_path =
        state_file.map_or_else(|| default_state_path(base, mesh, author), Path::to_path_buf);
    let record = DaemonRecord::new(
        pid,
        start,
        mesh.clone(),
        author.clone(),
        path::absolute(state_path)?,
    );
    Ok(Some(DaemonClaim {
        base: base.to_path_buf(),
        lock_path: registry::daemon_lock_path(base, mesh, author),
        record,
    }))
}

/// The record of the daemon lock, when it names a process that runs.
#[cfg(all(unix, feature = "host"))]
fn live_record(lock: &File) -> Option<super::registry::DaemonRecord> {
    use super::registry::{self, DaemonRecord};
    let written: Option<DaemonRecord> = registry::record_in(lock).ok().flatten();
    written.filter(|line| matches!(line.state(), registry::DaemonState::Live))
}

/// The pid of the live daemon that the record in the held lock file `lock` names, read from the handle that was
/// checked, with no second open of the path. The first start takes the lock
/// before it writes its record, so for a moment the file holds the record of an earlier daemon: a pid that does not
/// run now with the recorded start is not the holder, and the system may have given it to another process.
#[cfg(all(unix, feature = "host"))]
fn daemon_holder(lock: &File) -> Option<u32> {
    live_record(lock).map(|line| line.pid)
}

/// Why a run whose lock file is no longer at its path does not start: the daemon that holds the file at the path, or
/// the loss of the lock when nobody holds that file or the path names none. The caller holds the locks folder, so the
/// try of the lock races no start.
#[cfg(all(unix, feature = "host"))]
fn lost_lock(mesh: &MeshId, author: &Nickname, lock_path: &Path) -> SetupError {
    use super::registry;
    use std::fs::TryLockError;
    let file: File = match registry::open_existing(lock_path) {
        Ok(file) => file,
        Err(error) => return SetupError::internal(anyhow::Error::new(error).context(format!(
            "the lock file {} of this daemon is gone since the setup, so the run does not start: set up the mesh again",
            lock_path.display()
        ))),
    };
    match file.try_lock() {
        Err(TryLockError::WouldBlock) => SetupError::DaemonRuns {
            waited: None,
            mesh: mesh.clone(),
            nickname: author.clone(),
            holder: daemon_holder(&file).map_or_else(
                || DaemonHolder::Lock(lock_path.to_path_buf()),
                DaemonHolder::Process,
            ),
        },
        // The close of `file` at the return lets go of the lock that the try took.
        Ok(()) => SetupError::internal(anyhow::anyhow!(
            "the lock file {} of this daemon was replaced since the setup, and no daemon holds the new one, so the run does not start: set up the mesh again",
            lock_path.display()
        )),
        Err(TryLockError::Error(error)) => SetupError::internal(anyhow::Error::new(error).context(format!(
            "the lock file {} of this daemon was replaced since the setup, and its lock cannot be tried",
            lock_path.display()
        ))),
    }
}

/// One try at a lock file.
#[cfg(all(unix, feature = "host"))]
#[derive(Debug)]
pub(crate) enum LockTry {
    /// This process holds the lock of the file.
    Taken(File),
    /// Another open of the file holds the lock.
    Held {
        /// The pid of the live process that the file names as its holder, if it names one.
        holder: Option<u32>,
    },
}

/// Open the lock file at `lock_path` (made when it is missing) and try its lock once. `holder` reads the pid of the
/// live holder from a lock file that is held.
#[cfg(all(unix, feature = "host"))]
fn try_lock_file(lock_path: &Path, holder: fn(&File) -> Option<u32>) -> Result<LockTry> {
    let file = open_lock(lock_path)?;
    if try_lock(&file, lock_path)? {
        Ok(LockTry::Taken(file))
    } else {
        Ok(LockTry::Held {
            holder: holder(&file),
        })
    }
}

/// Make the locks folder of `claim` when it is missing, and take its lock: see [`LocksFolder`]. The wait for another
/// holder is bounded by `cap`, and sleeps on the runtime. `None`: the folder stayed held for the whole cap.
/// # Errors
/// The folder cannot be made, opened or locked.
#[cfg(all(unix, feature = "host"))]
pub(crate) async fn hold_locks_folder(
    claim: &super::daemon_lock::DaemonClaim,
    cap: Duration,
) -> Result<Option<LocksFolder>> {
    Ok(LocksFolder::hold_within(locks_folder_of(claim)?, cap).await?)
}

/// [`hold_locks_folder`] with one try and no wait. `None`: another start or run holds the folder.
/// # Errors
/// The folder cannot be made, opened or locked.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn try_hold_locks_folder(
    claim: &super::daemon_lock::DaemonClaim,
) -> Result<Option<LocksFolder>> {
    Ok(LocksFolder::try_hold(locks_folder_of(claim)?)?)
}

/// The locks folder of `claim`, made when it is missing.
/// # Errors
/// The folder cannot be made, or the lock path has no folder.
#[cfg(all(unix, feature = "host"))]
fn locks_folder_of(claim: &super::daemon_lock::DaemonClaim) -> Result<&Path> {
    use crate::util;
    use anyhow::Context as _;
    util::ensure_parent_private(Some(&claim.base), &claim.lock_path)?;
    claim
        .lock_path
        .parent()
        .context("the daemon lock file has no folder")
}

/// Take the daemon lock of `claim` and write its record into the lock file, as a start does and as a run does when a
/// cleaner deleted the file, for a caller that holds the lock of the locks folder. The file is never replaced: a new
/// file would not carry the lock, and the registry lists every file of the locks folder, so no temp file is made there.
/// # Errors
/// The lock file cannot be used, or the record cannot be written.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn take_daemon_lock_in(
    claim: &super::daemon_lock::DaemonClaim,
    _held: &LocksFolder,
) -> Result<LockTry> {
    use std::io::Write as _;
    let taken = try_lock_file(&claim.lock_path, daemon_holder)?;
    if let LockTry::Taken(file) = &taken {
        // One truncate and one write under the lock.
        let mut record_file = file;
        record_file.set_len(0)?;
        record_file.write_all(claim.record.to_line()?.as_bytes())?;
    }
    Ok(taken)
}

/// Take the lock of the member key at `lock_path` and write this process into it, as a start does and as a run does
/// when a cleaner deleted the file.
/// # Errors
/// The lock file cannot be used, or the line of the holder cannot be written.
#[cfg(all(unix, feature = "host"))]
pub(crate) fn take_key_lock(lock_path: &Path) -> Result<LockTry> {
    let mut taken = try_lock_file(lock_path, key_holder)?;
    if let LockTry::Taken(file) = &mut taken {
        record_key_holder(file)?;
    }
    Ok(taken)
}

/// The lock is an OS lock of a file, and the host feature builds on a unix system only (the process
/// helpers of the util crate call `kill` and read `proc_pidinfo` or `/proc`). A host build on another system is
/// refused here, so that a daemon with files never starts with no lock.
#[cfg(all(feature = "host", not(unix)))]
compile_error!(
    "the host feature needs a unix system: the lock of the one live daemon is an OS lock of a file"
);

/// The error of a start that finds the member key held.
#[cfg(all(unix, feature = "host"))]
fn key_held_error(state: &Path, holder: Option<u32>) -> anyhow::Error {
    anyhow::Error::from(SetupError::KeyHeld {
        key_file: key_path(state),
        holder,
        waited: None,
    })
}

/// The longest that a start waits for the run lock in all, whatever the counter does: a holder that keeps
/// writing the counter file must not hold a worker of the runtime for ever.
#[cfg(all(unix, feature = "host"))]
const RUN_LOCK_CAP: Duration = Duration::from_secs(30);
/// How long a start tries again for the lock of the run counter, while the holder lets go.
#[cfg(all(unix, feature = "host"))]
const KEY_LOCK_RETRY: Duration = Duration::from_secs(2);
/// The wait between two tries for the lock of the run counter.
#[cfg(all(unix, feature = "host"))]
const KEY_LOCK_STEP: Duration = Duration::from_millis(50);

/// A target with no files keeps no member key, so it takes no lock.
#[cfg(not(all(unix, feature = "host")))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the same signature as the version for a target with files"
)]
// the same type as the version for a target with files
fn hold_member_key(_state: Option<&Path>) -> Result<Option<sync::Arc<KeyLock>>> {
    Ok(None)
}

/// Take the exclusive lock on `<state>.run.lock`, which makes the allocation of a run one step across
/// processes and threads. The lock is held for one read and one write of the counter, so a holder lets go at
/// once. A holder that does not (in a sticky folder, a user who made the file first and locked it) must not block
/// a worker of the runtime for ever. The lock is tried again, in steps of `KEY_LOCK_STEP`, for as long as the
/// counter moves: when other starts take the lock in turn, each one writes the counter file, and a start that
/// waits in a queue of them is not stuck. The wait ends, and the start fails and names the file, when the counter
/// has not moved for `KEY_LOCK_RETRY`, and in any case after `RUN_LOCK_CAP`. The movement is read from the
/// modification time of the counter file with no link followed; a file system with a coarse clock (FAT keeps 2 s)
/// shows a movement late, which the cap bounds. The wait is a sleep of this thread, because the caller is not async: it
/// holds a worker for `KEY_LOCK_RETRY` when a holder does not let go. The lock goes with the returned file.
#[cfg(all(unix, feature = "host"))]
fn lock_run_counter(state: &Path, cancel: &AtomicBool) -> Result<File> {
    lock_run_counter_within(state, KEY_LOCK_RETRY, RUN_LOCK_CAP, cancel)
}

/// [`lock_run_counter`] with its two bounds as parameters: `stall` is how long the counter may stand still while
/// the lock is held by another start, and `cap` is the longest wait in all.
#[cfg(all(unix, feature = "host"))]
fn lock_run_counter_within(
    state: &Path,
    stall: Duration,
    cap: Duration,
    cancel: &AtomicBool,
) -> Result<File> {
    use std::fs::{self, TryLockError};
    use std::os::unix::fs::OpenOptionsExt as _;
    use std::thread;
    let lock_path = run_lock_path(state);
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(false).mode(0o600);
    options.custom_flags(no_link_flags());
    let lock = options.open(&lock_path)?;
    refuse_foreign_lock_file(&lock, &lock_path)?;
    // When the counter file was written last: a holder that lets go writes it, so a change is a start that made
    // progress, and the wait for it starts again.
    let run_path = run_path(state);
    // `symlink_metadata`: no link is followed. A link at the counter path moves only when it is replaced, and
    // another user cannot make progress by touching the file that the link points to.
    let moved = || {
        let meta: Option<fs::Metadata> = fs::symlink_metadata(&run_path).ok();
        meta.and_then(|meta| meta.modified().ok())
    };
    let mut last_move = moved();
    let started = Instant::now();
    let mut give_up = started + stall;
    loop {
        match lock.try_lock() {
            // The flag is read here as well as in the wait below: a lock that nobody holds, or one that the
            // holder let go while this worker slept, is taken without ever reaching the wait.
            Ok(()) if cancel.load(Ordering::Relaxed) => anyhow::bail!(
                "the start was cancelled before it took the run lock {}",
                lock_path.display()
            ),
            Ok(()) => return Ok(lock),
            Err(TryLockError::WouldBlock) => {
                if cancel.load(Ordering::Relaxed) {
                    anyhow::bail!(
                        "the start was cancelled while it waited for the run lock {}",
                        lock_path.display()
                    );
                }
                let now = Instant::now();
                let latest = moved();
                if latest != last_move {
                    last_move = latest;
                    give_up = now + stall;
                }
                // The stall bound restarts at each write of the counter; the cap does not: a holder that keeps
                // writing must not hold a worker of the runtime for ever.
                if now < give_up && now.saturating_duration_since(started) < cap {
                    thread::sleep(KEY_LOCK_STEP);
                    continue;
                }
                anyhow::bail!(
                    "the run lock {path} is held by another start, and the run counter has not moved for {wait} s, or the wait passed {limit} s: wait for it, or remove the file if no daemon runs",
                    path = lock_path.display(),
                    wait = stall.as_secs(),
                    limit = cap.as_secs()
                );
            }
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
    }
}

/// Keep `run` in `<state>.run`.
#[cfg(all(unix, feature = "host"))]
fn write_run(state: &Path, run: u64) -> Result<()> {
    use std::fs::{self, File, OpenOptions};
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let run_path = run_path(state);
    // A crash after the write and before the rename leaves the old counter, never a cut short one.
    let tmp_path = run_tmp_path(state);
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true).mode(0o600);
    options.custom_flags(no_link_flags());
    let mut file = options.open(&tmp_path)?;
    file.write_all(&run.to_le_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp_path, &run_path)?;
    // Without this, a power loss can undo the rename, and the next start repeats a run that peers saw.
    if let Some(folder) = run_path
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
    {
        File::open(folder)?.sync_all()?;
    }
    Ok(())
}

/// The last known run of `state` when its counter file is unreadable or deleted: the one that the key file
/// names, or 0.
#[cfg(all(unix, feature = "host"))]
fn run_without_counter(state: &Path) -> u64 {
    let last = last_recorded_run(state).unwrap_or(0);
    tracing::warn!(target: "habilis_network::lifecycle", last_known_run = last, "run counter file is unreadable, so its old run is unknown; the count restarts from the clock");
    last
}

/// A target with no files has no state to count in, so each start is run 1.
#[cfg(not(all(unix, feature = "host")))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the same signature as the file-backed version, so the caller is one call"
)]
fn next_run(
    _state: Option<&Path>,
    _member_known: bool,
    _cancel: &AtomicBool,
    _clock: Option<u64>,
) -> Result<u64> {
    Ok(1)
}

/// The member key of this node, kept in the state file. A target with no files (wasm, or a build
/// without `host`) has none: a key made at each start would prove nothing across restarts.
#[cfg(all(unix, feature = "host"))]
// the key is shared with the loop and its handlers, which hold clones
fn member_key(state: Option<&Path>) -> Result<Option<sync::Arc<identity::Identity>>> {
    // shared with the loop and its handlers, which hold clones
    Ok(Some(sync::Arc::new(load_or_create_identity(state)?)))
}

/// A target with no files has no member key.
#[cfg(not(all(unix, feature = "host")))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the same signature as the version for a target with files"
)]
// the key is shared with the loop and its handlers, which hold clones
fn member_key(_state: Option<&Path>) -> Result<Option<sync::Arc<identity::Identity>>> {
    Ok(None)
}

/// The state path that the member key and the run counter live under: the state file when there is one, and
/// otherwise, for a caller that asks for it (`keys_in_default_state`), the default state path of the mesh
/// under the runtime base. `None` keeps ephemeral keys.
#[cfg_attr(
    not(feature = "host"),
    expect(
        clippy::unnecessary_wraps,
        reason = "the same signature as the host version, which can fail to make the folder"
    )
)]
fn keys_state_path(
    state_file: Option<&Path>,
    runtime_base: Option<&Path>,
    mesh: &MeshId,
    author: &Nickname,
    in_default_state: bool,
) -> Result<Option<PathBuf>> {
    let explicit = state_file.map(Path::to_path_buf);
    #[cfg(feature = "host")]
    {
        use crate::util;
        if explicit.is_some() {
            return Ok(explicit);
        }
        let Some(base) = runtime_base.filter(|_| in_default_state) else {
            return Ok(None);
        };
        // The key file goes in the folder of the mesh, which the control socket would make later.
        util::ensure_mesh_runtime_dir(base, mesh.as_str())?;
        Ok(Some(default_state_path(base, mesh, author)))
    }
    #[cfg(not(feature = "host"))]
    {
        let _ = (runtime_base, mesh, author, in_default_state);
        Ok(explicit)
    }
}

/// The default state path of a mesh: `<runtime base>/<mesh folder>/<nickname>.state.json`, where the CLI keeps
/// the readiness file of a daemon that was given no `--state-file`.
#[cfg(feature = "host")]
pub(crate) fn default_state_path(base: &Path, mesh: &MeshId, author: &Nickname) -> PathBuf {
    use crate::util;
    util::mesh_runtime_dir(base, mesh.as_str()).join(format!("{author}.state.json"))
}

/// The chunk folder of a node: `<runtime base>/<mesh folder>/<nickname>.chunks`. A run clears it when it starts.
#[cfg(feature = "host")]
pub(crate) fn default_chunks_path(base: &Path, mesh: &MeshId, author: &Nickname) -> PathBuf {
    use crate::util;
    util::mesh_runtime_dir(base, mesh.as_str()).join(format!("{author}.chunks"))
}

/// The keys of this run, under the state path that [`keys_state_path`] gives. `mesh` is the mesh id and the
/// nickname of this member.
async fn run_keys_for(
    state_file: Option<&Path>,
    runtime_base: Option<&Path>,
    keys_in_default_state: bool,
    (mesh, author): (&MeshId, &Nickname),
    // shared with every clone of the keys; `None` where the lock was not taken before the setup
    key_lock: Option<sync::Arc<KeyLock>>,
) -> Result<RunKeys> {
    let keys_path = keys_state_path(
        state_file,
        runtime_base,
        mesh,
        author,
        keys_in_default_state,
    )?;
    run_keys_off_the_runtime(keys_path, key_lock).await
}

/// The flag of a start that nobody cancels, for the tests of the run counter.
#[cfg(test)]
static NEVER_CANCELLED: AtomicBool = AtomicBool::new(false);

/// Sets its flag when it drops: the cancel signal of a worker that cannot be stopped from outside.
struct CancelOnDrop(
    // shared with the worker, which reads it at each step of its wait
    sync::Arc<AtomicBool>,
);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// [`run_keys`] or [`run_keys_holding`], on a blocking worker: the wait for the run lock sleeps its thread, for
/// 30 s at the most, and it must not stop the timers of a runtime that runs on one thread. A browser has no such
/// worker (`spawn_blocking` needs `rt-multi-thread`), and a target with no files has no lock to wait for.
#[cfg_attr(
    not(feature = "host"),
    expect(
        clippy::unused_async,
        reason = "a target with no blocking worker runs the keys inline, and keeps the signature"
    )
)]
async fn run_keys_off_the_runtime(
    keys_path: Option<PathBuf>,
    // the lock is shared with every clone of the keys, and the last one to drop frees it
    key_lock: Option<sync::Arc<KeyLock>>,
) -> Result<RunKeys> {
    // The worker cannot be stopped from outside: when this future is dropped (the setup was cancelled) the guard
    // sets the flag, and the wait for the run lock ends at its next step and takes nothing.
    // shared by the worker, which reads it, and the guard, which sets it
    let cancel = sync::Arc::new(AtomicBool::new(false));
    // the second handle, for the guard
    let _cancel_on_drop = CancelOnDrop(sync::Arc::clone(&cancel));
    let run = move || match key_lock {
        Some(held) => run_keys_holding(keys_path.as_deref(), Some(held), &cancel),
        // a new mesh has a random id, so its default state path cannot be held by another start
        None => run_keys(keys_path.as_deref(), &cancel),
    };
    #[cfg(feature = "host")]
    {
        task::spawn_blocking(run).await?
    }
    #[cfg(not(feature = "host"))]
    {
        run()
    }
}

/// The state path of the keys of a start, as far as it is known before the endpoint is bound: the explicit
/// state file, or the default path of a mesh that the id names (a join or a topic). A new mesh has no id yet,
/// and a random one, so its default state path is nobody else's.
/// The id of the mesh that a start joins, known before setup: `None` for a new mesh, whose id setup mints.
#[cfg(feature = "host")]
fn known_mesh_id(kind: &SetupKind) -> Option<MeshId> {
    match kind {
        SetupKind::Join { mesh, .. } | SetupKind::Topic { mesh, .. } => Some(
            MeshId::try_new(&mesh.to_string())
                .expect("Mesh::to_string always produces a valid MeshId"),
        ),
        SetupKind::Create { .. } => None,
    }
}

fn early_keys_state_path(
    kind: &SetupKind,
    state_file: Option<&Path>,
    runtime_base: Option<&Path>,
    keys_in_default_state: bool,
    author: &Nickname,
) -> Result<Option<PathBuf>> {
    match kind {
        SetupKind::Join { mesh, .. } | SetupKind::Topic { mesh, .. } => {
            let id = MeshId::try_new(&mesh.to_string())
                .expect("Mesh::to_string always produces a valid MeshId");
            keys_state_path(state_file, runtime_base, &id, author, keys_in_default_state)
        }
        SetupKind::Create { .. } => Ok(state_file.map(Path::to_path_buf)),
    }
}

/// The keys of this run. The member key comes from the state file. The session key is the one that
/// signs frames and is the seal key, so it must be new each run: a restart that reused it would sign
/// as the old run.
fn run_keys(state: Option<&Path>, cancel: &AtomicBool) -> Result<RunKeys> {
    run_keys_holding(state, hold_member_key(state)?, cancel)
}

/// [`run_keys`] for a start that holds the lock of the member key of `state` already: the setup takes it
/// before it binds an endpoint, so a refused start leaves nothing behind.
fn run_keys_holding(
    state: Option<&Path>,
    // the lock is shared with every clone of the keys, and the last one to drop frees it
    key_lock: Option<sync::Arc<KeyLock>>,
    cancel: &AtomicBool,
) -> Result<RunKeys> {
    // read before `member_key` makes the file: a member key that exists is from an earlier start
    let member_known = state.is_some_and(|state| state.with_extension("key").exists());
    Ok(RunKeys {
        key_lock,
        keys_state: state.map(Path::to_path_buf),
        // shared with the loop and its handlers, which hold clones
        session: sync::Arc::new(identity::Identity::generate()),
        member: member_key(state)?,
        run: next_run(state, member_known, cancel, clock::unix_micros())?,
    })
}

/// The caller owns an endpoint that it injected; the engine owns the one that it binds.
fn owner_of(injected: Option<&InjectedEndpoint>) -> EndpointOwner {
    if injected.is_none() {
        EndpointOwner::Engine
    } else {
        EndpointOwner::Caller
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "the setup is one assembly of the mesh, in the order that its parts need"
)]
async fn setup_mesh_inner(kind: SetupKind, params: SetupParams) -> Result<EventLoopConfig> {
    let SetupParams {
        author,
        max_connections,
        runtime_base,
        state_file,
        keys_in_default_state,
        sink,
        cohost: cohost_override,
        live_count,
        endpoint: injected,
        protocols,
        transports,
    } = params;
    // The daemon lock of a mesh that the start knows is taken first, before the member key, an endpoint or a file of
    // the member: a start that a daemon of its nickname holds the lock of fails with `DaemonRuns`, before it makes a
    // file of the member. A start that fails later drops the lock, which cuts its record, so the lock file names no
    // daemon. A new mesh has a random id, so no daemon holds its lock, and it takes the lock once it has the id.
    #[cfg(feature = "host")]
    let known_lock: Option<DaemonLock> = match known_mesh_id(&kind) {
        Some(id) => {
            hold_daemon_lock(runtime_base.as_deref(), &id, &author, state_file.as_deref()).await?
        }
        None => None,
    };
    // The member key is taken next, before an endpoint is bound or a topic joined: a start that another
    // daemon holds the key of fails with nothing left behind.
    tracing::info!(target: "habilis_network::lifecycle", phase = "member_key_lock", "startup phase started");
    let early_state = early_keys_state_path(
        &kind,
        state_file.as_deref(),
        runtime_base.as_deref(),
        keys_in_default_state,
        &author,
    )?;
    let key_lock = hold_member_key(early_state.as_deref())?;
    tracing::info!(target: "habilis_network::lifecycle", phase = "member_key_lock", "startup phase completed");
    let endpoint_owner = owner_of(injected.as_ref());
    // The localhost binding is owned + bound by the caller; the engine only needs
    // the resolved port for the `ready` event. `Some(0)` (ephemeral) is resolved
    // caller-side and passed back in here as the real port.
    let mesh_config = validated_mesh_config(&kind)?;
    let lookups = mesh_config.lookups.clone();
    let relay_transport =
        transport::PayloadPath::from(mesh_config.transport.allows(Transport::Relay));
    // An injected endpoint has the sockets that it was bound with: one without UDP makes a
    // node without UDP, or a pair would probe over IP and never link. Narrowed before the
    // check of `member_transports`, which refuses a node that could link to nobody.
    let injected_udp = injected.as_ref().is_none_or(|injected| injected.udp);
    let transports = transports.udp(transports.udp && injected_udp);
    let transports = member_transports(&lookups, transports, &mesh_config.transport)?;
    // The off-loop rung channel: the backgrounded startup probe and the
    // beacon's liveness self-monitor publish a chosen rung here; the
    // event loop applies each decision, in the order that they were sent (re-register + re-home),
    // without ever running a list walk on the sole loop. The channel has no initial value: the
    // setup homes on the optimistic rung 0 (empty list ⇒ `None`), and the probe sends a decision
    // only when its verdict is another rung.
    let list: Vec<_> = relay_list(&lookups.relay_lookup).collect();
    let (rung_tx, rung_rx) = mpsc::unbounded_channel();
    // The table of the node, made before the acceptors that read it and before the endpoint that
    // reports its connections to it from the first handshake on. An endpoint that the caller
    // injected brought its own table, and the node uses that one.
    let admission = injected.as_ref().map_or_else(
        || transport::SignalAdmission::new(max_connections),
        |injected| injected.admission.clone(),
    );
    let (unicast_rx, unicast_acceptor) = unicast_inbox(relay_transport, admission.clone());
    let (chunk_rx, chunk_acceptor) = chunk_inbox(relay_transport, admission.clone());

    let build = SetupBuild {
        author: &author,
        sink: sink.as_ref(),
        max_connections,
        lookups: &lookups,
        unicast_acceptor: &unicast_acceptor,
        chunk_acceptor: &chunk_acceptor,
        admission: &admission,
        // The mesh policy's `multihop`, on a node that has a direct path for its underlay to
        // forward over: UDP, or a WebRTC data channel when IP is cleared. With neither there is
        // no direct path, and no handle.
        multihop: mesh_config.transport.allows(Transport::Multihop)
            && (transports.udp || transports.webrtc),
        transports,
        protocols: sync::Mutex::new(protocols),
        rung_tx: &rung_tx,
        relay_transport,
    };
    tracing::info!(target: "habilis_network::lifecycle", phase = "assemble", "startup phase started");
    let Assembled {
        mesh_id,
        mesh_name,
        endpoint,
        router,
        gossip,
        topic,
        rdv,
        cohost,
        mesh_password,
        mesh_key,
        mint_mesh,
        #[cfg(feature = "multihop")]
            multihop: multihop_handle,
        #[cfg(feature = "multihop")]
        underlay_webrtc,
        lan_contacts,
        webrtc,
        webrtc_admission,
        address_book,
        webrtc_ice,
        topic_string,
        prober_closes,
    } = assemble(kind, &build, injected).await?;
    tracing::info!(target: "habilis_network::lifecycle", phase = "assemble", "startup phase completed");
    // Before the first claim of a beacon, which comes after the setup.
    webrtc_admission.watch_own_beacon(rdv.id, rdv.beacon_begun.clone());
    // Read out of `build` before anything below moves what it borrows
    // (`author`, `sink`, `rung_tx`).

    // A step below that fails ends the setup: it closes the endpoint and waits for the probes of the busy rungs, as
    // the end of a run does, so no endpoint drops unclosed.
    let assembled_endpoints = || OwnedEndpoints {
        router: router.clone(),
        owner: endpoint_owner,
        #[cfg(feature = "multihop")]
        multihop: multihop_handle.clone(),
    };
    #[cfg(feature = "host")]
    let daemon_lock: Option<DaemonLock> = match known_lock {
        Some(lock) => Some(lock),
        None => match hold_daemon_lock(
            runtime_base.as_deref(),
            &mesh_id,
            &author,
            state_file.as_deref(),
        )
        .await
        {
            Ok(lock) => lock,
            Err(error) => {
                return Err(close_assembled(assembled_endpoints(), prober_closes, error).await);
            }
        },
    };
    tracing::info!(target: "habilis_network::lifecycle", phase = "run_keys", "startup phase started");
    let keys = match run_keys_for(
        state_file.as_deref(),
        runtime_base.as_deref(),
        keys_in_default_state,
        (&mesh_id, &author),
        key_lock,
    )
    .await
    {
        Ok(keys) => keys,
        Err(error) => {
            return Err(close_assembled(assembled_endpoints(), prober_closes, error).await);
        }
    };
    tracing::info!(target: "habilis_network::lifecycle", phase = "run_keys", "startup phase completed");
    Ok(EventLoopConfig {
        mesh: MeshSpec {
            mesh: mesh_id,
            name: mesh_name,
            topic_string,
            mint_mesh,
            author,
            // The mesh spec and the loop state both hold the keys, so they are shared.
            keys,
            mesh_password,
            mesh_key,
        },
        transports: TransportSet {
            webrtc,
            webrtc_enabled: transports.webrtc,
            webrtc_admission,
            webrtc_ice,
            address_book,
            local_udp_transport: UdpTransport::from(transports.udp),
            relay_transport,
            #[cfg(feature = "multihop")]
            multihop: multihop_handle,
            #[cfg(feature = "multihop")]
            underlay_webrtc,
        },
        endpoints: Endpoints {
            topic,
            gossip,
            endpoint,
            endpoint_owner,
            router,
            unicast_rx,
            chunk_rx,
            lan_contacts,
        },
        rendezvous: RendezvousConfig {
            rendezvous_params: rdv,
            rung_rx,
            // Off the critical path: nothing below blocks `ready`, which `run` emits
            // once the IPC socket accepts. Confirm/correct the optimistic rung 0 in the
            // background (covers a joiner, which has no beacon self-monitor of its own).
            rung_probe: spawn_startup_rung_confirmation(list, rung_tx),
            prober_closes,
            cohost: cohost_override.unwrap_or(cohost),
        },
        runtime: RuntimeConfig {
            sink,
            max_connections,
            runtime_base,
            state_file,
            live_count,
            // Default to the CLI driver; the in-process sessions
            // overwrite `cfg.runtime.driver` before handing it to `daemon::run`.
            driver: DriverMode::Cli,
            #[cfg(feature = "host")]
            owner: None,
            #[cfg(feature = "host")]
            daemon_lock,
        },
    })
}

/// Closes what assemble made for a setup that fails after it, and gives the error of the setup back.
async fn close_assembled(
    owned: OwnedEndpoints,
    prober_closes: Vec<oneshot::Receiver<()>>,
    error: anyhow::Error,
) -> anyhow::Error {
    tokio::join!(
        owned.close(),
        super::cohost_arm::wait_for_prober_closes(prober_closes)
    );
    error
}

async fn assemble(
    kind: SetupKind,
    build: &SetupBuild<'_>,
    injected: Option<InjectedEndpoint>,
) -> Result<Assembled> {
    Ok(match kind {
        SetupKind::Create {
            name,
            config,
            advertise,
            password,
            invite_only,
        } => {
            setup_create(
                build,
                CreateSetup {
                    name,
                    config,
                    advertise,
                    password,
                    invite_only,
                },
                injected,
            )
            .await?
        }
        kind @ (SetupKind::Join { .. } | SetupKind::Topic { .. }) => {
            setup_join(build, kind, injected).await?
        }
    })
}

/// Stand up the gossip overlay, and with it the one admission table and ICE
/// profile this node uses.
///
/// Shared by both attach arms because the coupling is what matters: the signal
/// acceptor built inside [`build_mesh`] gets a clone of the *same* table
/// `EventLoopState` gets. Two tables would be two ceilings, each enforcing half
/// of one — the failure `SignalAdmission` exists to make impossible.
///
/// A loopback mesh gathers host candidates only. Anything else would put STUN
/// packets on the wire from a mesh whose whole point is that it makes no
/// external network call.
fn build_overlay(
    build: &SetupBuild<'_>,
    mesh: &Mesh,
    endpoint: &Endpoint,
    webrtc: &habilis_network_iroh_webrtc_transport::WebRtcHandle,
    admission: transport::SignalAdmission,
) -> (
    net::Gossip,
    Router,
    transport::SignalAdmission,
    memory::MemoryLookup,
    transport::IceProfile,
) {
    let ice = transport::IceProfile {
        host_only: lookup::stays_on_this_host(mesh.is_loopback(), build.transports),
    };
    let unicast = build.unicast_acceptor.clone();
    let webrtc_lane = build
        .transports
        .webrtc
        .then(|| (webrtc.clone(), admission.clone(), ice));
    let protocols: CallerProtocols = build.take_protocols().protocol(
        transport::CHUNKS_ALPN.to_vec(),
        build.chunk_acceptor.clone(),
    );
    let (gossip, router, address_book) = build_mesh(
        endpoint.clone(),
        build.max_connections,
        Some(unicast),
        webrtc_lane,
        transport::PathGate::Table(admission.clone()),
        protocols,
        lookup::GatePolicy {
            relay_transport: build.relay_transport.relay_allowed(),
            needs_session: webrtc::lane_needs::local_needs_webrtc_lane(UdpTransport::from(
                build.transports.udp,
            )),
        },
    );
    (gossip, router, admission, address_book, ice)
}

/// The value cluster [`setup_create`] needs beyond the shared [`SetupBuild`]
/// handles — mirrors [`SetupKind::Create`]'s fields one-for-one.
struct CreateSetup {
    name: MeshName,
    config: MeshConfig,
    advertise: Option<MeshName>,
    password: Option<Password>,
    invite_only: bool,
}

/// Mint a new mesh: seed + optional password stretch, then stand up the
/// endpoint, gossip overlay and rendezvous. The origin co-hosts the
/// rendezvous immediately ([`CoHostPolicy::Eager`]): it has no bootstrap
/// dial to self-collide with, and an otherwise empty mesh needs a beacon
/// from t=0.
async fn setup_create(
    build: &SetupBuild<'_>,
    create: CreateSetup,
    injected: Option<InjectedEndpoint>,
) -> Result<Assembled> {
    let CreateSetup {
        name,
        config,
        advertise,
        password,
        invite_only,
    } = create;
    let sink = build.sink;
    let author = build.author;

    let mut seed = [0u8; 32];
    rand::rng().fill_bytes(&mut seed);

    let mut mesh = Mesh::try_new(Seed::new(seed), name.clone(), config)?;
    // Invite-only: mint the invite root + issuer keypair and bake the issuer
    // pubkey into the id BEFORE it is rendered. Cheap (random keys, no Argon2).
    if invite_only {
        mesh.set_invite();
    }
    // Password: on a plain mesh it stretches the topic (the verifier is baked
    // into the id) off the async worker; on an invite-only mesh the topic is
    // already gated by the invite root, so the password only wraps minted
    // invites — retained, never folded into derivation. Either way the raw
    // password is returned (not dropped) so the daemon can key tickets with it.
    let (mesh, mesh_password) = match (password, invite_only) {
        // Argon2id costs ~100ms, so on a host it goes to a blocking worker.
        // There is no such worker in a browser — `spawn_blocking` needs
        // `rt-multi-thread` — so it runs inline and janks the frame it lands on.
        // Acceptable: it happens once, at join, on a passworded mesh only.
        #[cfg(feature = "host")]
        (Some(password), false) => {
            task::spawn_blocking(move || {
                let mut mesh = mesh;
                mesh.set_password(password.clone());
                (mesh, Some(password))
            })
            .await?
        }
        #[cfg(not(feature = "host"))]
        (Some(password), false) => {
            let mut mesh = mesh;
            mesh.set_password(password.clone());
            (mesh, Some(password))
        }
        (password, _) => (mesh, password),
    };
    let mesh_key = mesh.mesh_key();
    // The creator alone retains its full mesh (issuer key + root) to mint from.
    let mint_mesh = mesh.requires_invite().then(|| mesh.clone());
    let id_str = mesh.to_string();
    let mesh_id = MeshId::try_new(&id_str).expect("Mesh::to_string always produces a valid MeshId");

    // The one place the protocol's byte-shaped TopicId becomes iroh-gossip's.
    // Keeping the conversion here is what lets habilis-network-protocol build
    // without iroh-gossip at all (see habilis_network_protocol::topic).
    let topic_id = proto::TopicId::from_bytes(mesh.topic_id().to_bytes());

    #[cfg_attr(
        not(feature = "multihop"),
        expect(
            unused_variables,
            reason = "no multihop handle without the `multihop` feature — see `build_member_endpoint`"
        )
    )]
    let (endpoint, multihop, webrtc, admission, underlay_webrtc) =
        build_member_endpoint(build, topic_id, injected).await?;

    sink.emit(NodeEvent::Info(format!(
        "created #{name} and joined as <{author}>"
    )));
    if mesh.requires_password() {
        sink.emit(NodeEvent::Info(
            "password-protected — joiners must present the password".to_owned(),
        ));
    }
    if mesh.requires_invite() {
        sink.emit(NodeEvent::Info(
            "invite-only — joiners need a minted invite".to_owned(),
        ));
    }
    if let Some(directory) = &advertise {
        sink.emit(NodeEvent::Info(format!("advertising on #{directory}")));
    }
    // `ready` is emitted by `run`, once the IPC socket accepts — not here.
    let lan_contacts = lookup::lan_contacts(&endpoint, build.lookups, topic_id).await?;
    lifecycle::log_ready(
        topic_id,
        name.as_str(),
        author.as_str(),
        mesh.network_label(),
    );

    let (gossip, router, webrtc_admission, address_book, webrtc_ice) =
        build_overlay(build, &mesh, &endpoint, &webrtc, admission);
    let rdv = rendezvous_params(
        &mesh,
        topic_id,
        build.lookups,
        build.transports,
        build.rung_tx.clone(),
    );
    // Creator has no peers yet — bootstrap is empty.
    let topic = split::subscribe_mesh(&gossip, topic_id, rdv.id, []).await?;

    // The creator offers no rung: its own beacon binds one, and `claim` settles the endpoint and the
    // book on it. A rung that nobody has read as ours can be the rung of another mesh.
    register_rendezvous(&address_book, &rdv, &[]);

    Ok(Assembled {
        mesh_id,
        mesh_name: name,
        endpoint,
        router,
        gossip,
        topic,
        rdv,
        cohost: CoHostPolicy::Eager,
        mesh_password,
        mesh_key,
        mint_mesh,
        #[cfg(feature = "multihop")]
        multihop,
        #[cfg(feature = "multihop")]
        underlay_webrtc,
        lan_contacts,
        webrtc,
        webrtc_admission,
        address_book,
        webrtc_ice,
        topic_string: None,
        prober_closes: Vec::new(),
    })
}

/// Attach to an existing mesh. Join and Topic share one attach path;
/// they differ only in the co-host policy (Topic has no distinguished
/// creator, so its first peer must beacon) and the startup line. Like
/// `create`, non-blocking on the *mesh*: the subscribe below only kicks off a
/// background connect, so a joiner is never invisible while bootstrapping and
/// `ready` never waits for a peer. It does wait for the IPC socket — see
/// `run`.
async fn setup_join(
    build: &SetupBuild<'_>,
    kind: SetupKind,
    injected: Option<InjectedEndpoint>,
) -> Result<Assembled> {
    let sink = build.sink;
    let author = build.author;

    let (mesh, mesh_password, cohost, topic_string) = match kind {
        SetupKind::Join { mesh, password } => (mesh, password, CoHostPolicy::Deferred, None),
        // A topic mesh is always passwordless.
        SetupKind::Topic { mesh, topic_string } => {
            (mesh, None, CoHostPolicy::EagerProbed, Some(topic_string))
        }
        SetupKind::Create { .. } => unreachable!("outer arm excludes Create"),
    };
    let mesh_key = mesh.mesh_key();
    let id_str = mesh.to_string();
    let mesh_id = MeshId::try_new(&id_str).expect("Mesh::to_string always produces a valid MeshId");
    // The one place the protocol's byte-shaped TopicId becomes iroh-gossip's.
    // Keeping the conversion here is what lets habilis-network-protocol build
    // without iroh-gossip at all (see habilis_network_protocol::topic).
    let topic_id = proto::TopicId::from_bytes(mesh.topic_id().to_bytes());

    #[cfg_attr(
        not(feature = "multihop"),
        expect(
            unused_variables,
            reason = "no multihop handle without the `multihop` feature — see `build_member_endpoint`"
        )
    )]
    let (endpoint, multihop, webrtc, admission, underlay_webrtc) =
        build_member_endpoint(build, topic_id, injected).await?;

    let lan_contacts = lookup::lan_contacts(&endpoint, build.lookups, topic_id).await?;
    let rdv = rendezvous_params(
        &mesh,
        topic_id,
        build.lookups,
        build.transports,
        build.rung_tx.clone(),
    );
    let (gossip, router, webrtc_admission, address_book, webrtc_ice) =
        build_overlay(build, &mesh, &endpoint, &webrtc, admission);
    // Must precede the join (the subscribe below): the peer resolves the rendezvous id via
    // this registered address — the loopback port ladder (loopback-only) or
    // the chosen relay rung (reachable across machines).
    let read = beacon::read_busy_rungs(&rdv, SETUP_RUNG_READ).await;
    let offered = rungs_offered_at_setup(&read.answers);
    register_rendezvous(&address_book, &rdv, &offered);
    // We subscribe, background-connect to the rendezvous, and — for a plain
    // join — `daemon::run` defers co-hosting our own (same seed-id) rendezvous
    // until we are meshed, so we never register a duplicate `rendezvous_id` on
    // the shared pinned relay that could capture our own bootstrap dial. A
    // topic instead claims eagerly (probe-first) so the first peer beacons.
    // See `EventLoopConfig::cohost`.
    // A webrtc-shaped lookup-only node must not bootstrap-dial the
    // rendezvous yet: the graft waits for its session (see
    // `transport::webrtc::rendezvous::rendezvous_graftable`); the heal tick grafts once
    // it is attached.
    let needs_session = webrtc::session_policy::node_graft_needs_session(
        build.relay_transport.relay_allowed(),
        UdpTransport::from(build.transports.udp),
    );
    let bootstrap = if needs_session { vec![] } else { vec![rdv.id] };
    let topic = split::subscribe_mesh(&gossip, topic_id, rdv.id, bootstrap).await?;

    // `ready` is emitted by `run`, once the IPC socket accepts — not here.
    lifecycle::log_ready(
        topic_id,
        mesh.name().as_str(),
        author.as_str(),
        mesh.network_label(),
    );
    // A topic gossip announces the raw string, not the derived `#name` — the
    // name is lossy and the string is what a user shares to meet peers.
    sink.emit(NodeEvent::Info(match &topic_string {
        Some(raw_topic) => format!("joined topic {raw_topic} as <{author}>"),
        None => format!("joined #{} as <{author}>", mesh.name()),
    }));

    Ok(Assembled {
        mesh_id,
        mesh_name: mesh.name().clone(),
        endpoint,
        router,
        gossip,
        topic,
        rdv,
        cohost,
        mesh_password,
        mesh_key,
        // A joiner holds no issuer key, so it can never mint — even after
        // redeeming an invite-only mesh.
        mint_mesh: None,
        #[cfg(feature = "multihop")]
        multihop,
        #[cfg(feature = "multihop")]
        underlay_webrtc,
        lan_contacts,
        webrtc,
        webrtc_admission,
        address_book,
        webrtc_ice,
        topic_string,
        prober_closes: read.closes,
    })
}

#[cfg(all(test, feature = "host"))]
mod tests {
    #[cfg(all(unix, feature = "host"))]
    use crate::daemon::state::RunKeys;
    #[cfg(all(unix, feature = "host"))]
    use crate::protocol::AuthorKey;
    #[cfg(all(unix, feature = "host"))]
    use crate::protocol::{Mesh, MeshId};
    use crate::util::js_number::{JsUint, MAX_SAFE_INTEGER};
    #[cfg(all(unix, feature = "host"))]
    use std::path::{Path, PathBuf};
    #[cfg(all(unix, feature = "host"))]
    use std::thread;
    use std::{env, fs, mem, process};

    #[cfg(all(unix, feature = "host"))]
    fn member_key(keys: &RunKeys) -> Option<AuthorKey> {
        let member = keys.member.as_ref();
        member.map(|member| member.author_key())
    }

    #[cfg(all(unix, feature = "host"))]
    fn member_of(keys: &RunKeys) -> AuthorKey {
        let member = keys.member.as_ref().expect("a member key");
        member.author_key()
    }

    /// A temp dir that goes away when the test ends, also when an assert fails.
    ///
    /// The name ends in the pid. Two live processes never share a pid, and each test of this binary uses its own
    /// name, so no 2 tests meet in one dir. A process that was killed runs no drop and leaves its dir, and the
    /// system gives pids in order and starts again after the last one, so a later process can get the same pid:
    /// `new` removes the dir first, so a test never reads the files of a dead one.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            use std::io;
            let dir = env::temp_dir().join(format!("{name}-{}", process::id()));
            // a dir that stays would give the test the state of a dead process: fail here, not in an assert
            match fs::remove_dir_all(&dir) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => panic!(
                    "the old temp dir {} cannot be removed: {error}",
                    dir.display()
                ),
            }
            fs::create_dir_all(&dir).expect("a temp dir");
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    /// A second start that meets the held lock names the daemon that holds it. The first start takes the lock
    /// before it writes its record, so for a moment the lock file still holds the record of an earlier daemon
    /// that is dead: the error must not name that pid, which the system may have given to another process.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_meets_a_held_lock_does_not_name_the_pid_of_a_dead_daemon() {
        use crate::daemon::registry::{self, DaemonRecord};
        use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
        use crate::util;
        use crate::util::process as system;
        use crate::util::process_start::ProcessStart;
        use std::io::Write as _;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-dead-holder");
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([4u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let author = Nickname::try_new("swift-cedar").expect("a nickname");
        // A dead daemon: a child that ran, and that this test stopped and reaped.
        let mut child: process::Child = process::Command::new("sleep")
            .arg("120")
            .spawn()
            .expect("a child");
        let pid = child.id();
        let ProcessStart::Live(start) = system::start_of(pid) else {
            panic!("the start of the child (pid {pid}) could not be read");
        };
        child.kill().expect("the child is stopped");
        child.wait().expect("the child is reaped");
        let state = dir.path().join("state.json");
        let record = DaemonRecord::new(
            pid,
            JsUint::new(start).expect("a start below the bound"),
            id.clone(),
            author.clone(),
            state,
        );
        let lock_path = registry::daemon_lock_path(dir.path(), &id, &author);
        util::ensure_parent_private(Some(dir.path()), &lock_path).expect("a private folder");
        let mut first = super::open_lock(&lock_path).expect("a lock file");
        let line = record.to_line().expect("a line");
        first
            .write_all(line.as_bytes())
            .expect("the record of the dead daemon");
        assert!(
            super::try_lock(&first, &lock_path).expect("a try"),
            "the first start takes the lock"
        );

        let error = super::hold_daemon_lock_now(Some(dir.path()), &id, &author, None)
            .expect_err("a held lock refuses the second start");

        let message = error.to_string();
        assert!(
            !message.contains(&format!("pid {pid}")),
            "the error names the pid of a dead daemon: {message}"
        );
        assert!(
            message.contains(&format!(
                "a process holds the daemon lock {}",
                lock_path.display()
            )),
            "the error does not say that a process holds the lock, and where: {message}"
        );
        assert!(
            !message.contains("another daemon already runs"),
            "the error says that a daemon runs, which no live record shows: {message}"
        );
    }

    /// The control of the test above: the record of a daemon that runs is still named, so the filter hides no
    /// live holder. This test process stands for the live daemon.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_meets_a_held_lock_names_the_pid_of_a_live_daemon() {
        use crate::daemon::registry::{self, DaemonRecord};
        use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
        use crate::util;
        use crate::util::process as system;
        use crate::util::process_start::ProcessStart;
        use std::io::Write as _;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-live-holder");
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([4u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let author = Nickname::try_new("swift-cedar").expect("a nickname");
        let pid = process::id();
        let ProcessStart::Live(start) = system::start_of(pid) else {
            panic!("the start of this process (pid {pid}) could not be read");
        };
        let state = dir.path().join("state.json");
        let record = DaemonRecord::new(
            pid,
            JsUint::new(start).expect("a start below the bound"),
            id.clone(),
            author.clone(),
            state,
        );
        let lock_path = registry::daemon_lock_path(dir.path(), &id, &author);
        util::ensure_parent_private(Some(dir.path()), &lock_path).expect("a private folder");
        let mut first = super::open_lock(&lock_path).expect("a lock file");
        let line = record.to_line().expect("a line");
        first
            .write_all(line.as_bytes())
            .expect("the record of the live daemon");
        assert!(
            super::try_lock(&first, &lock_path).expect("a try"),
            "the first start takes the lock"
        );

        let error = super::hold_daemon_lock_now(Some(dir.path()), &id, &author, None)
            .expect_err("a held lock refuses the second start");

        let message = error.to_string();
        assert!(
            message.contains(&format!("pid {pid}")),
            "the error names the live holder: {message}"
        );
    }

    /// A start that meets the held lock of a live daemon is refused with the same typed error as a start that meets
    /// its socket: both say that a daemon of the nickname runs on the mesh in this runtime folder.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_meets_a_held_daemon_lock_is_refused_as_a_running_daemon() {
        use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-held-daemon-runs");
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([5u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let author = Nickname::try_new("swift-cedar").expect("a nickname");
        let held = super::hold_daemon_lock_now(Some(dir.path()), &id, &author, None)
            .expect("the first start takes the lock");

        let error = super::hold_daemon_lock_now(Some(dir.path()), &id, &author, None)
            .expect_err("a held lock refuses the second start");

        drop(held);
        let refusal: Option<&super::SetupError> = error.downcast_ref();
        assert!(
            matches!(
                refusal,
                Some(super::SetupError::DaemonRuns { holder: super::DaemonHolder::Process(pid), .. }) if *pid == process::id()
            ),
            "a held lock is not refused as a running daemon that names its pid: {error:?}"
        );
    }

    /// The lock of the one live daemon of a nickname is free when its holder drops, even while a copy of the lock
    /// descriptor lives. A child that a test or a daemon spawns holds a copy of every descriptor between its fork
    /// and its exec, and a `flock` belongs to the open file description that the copies share: a close of the file
    /// alone left the lock with the copy, and a restart of the nickname in that moment was refused as "another
    /// daemon already runs". A `try_clone` is such a copy.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_daemon_lock_is_free_after_its_holder_drops_while_a_copy_of_the_descriptor_lives() {
        use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-daemon-lock-copy");
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([5u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let author = Nickname::try_new("swift-cedar").expect("a nickname");
        let held = super::hold_daemon_lock_now(Some(dir.path()), &id, &author, None)
            .expect("the first start")
            .expect("a runtime base has a daemon lock");
        // a copy of the descriptor, as the child of a fork holds it before its exec
        let copy = held
            .file()
            .try_clone()
            .expect("a copy of the lock descriptor");

        drop(held);

        let again = super::hold_daemon_lock_now(Some(dir.path()), &id, &author, None);
        assert!(
            again.is_ok(),
            "the restart takes the daemon lock while a copy of the descriptor lives: {again:?}"
        );
        // the copy lives until here, so the restart above ran while it was open
        drop(copy);
    }

    /// The member key, the run counter and the lock live in the folder of the state file. A user that can write
    /// that folder can unlink or rename them while they are held, and a second start then reads the same
    /// member key at a higher run and replaces the first session. A folder that others can write is refused
    /// unless it has the sticky bit (like `/tmp`), which stops other users from unlinking or renaming files
    /// that they do not own. A private folder is the normal case.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_state_folder_that_others_can_write_without_the_sticky_bit_is_refused() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = TempDir::new("habilis-shared-folder");
        let state = dir.path().join("session.json");
        let folder = |mode: u32| {
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(mode)).expect("a mode");
        };

        folder(0o777);
        let open = super::hold_member_key(Some(&state));
        let refusal: Option<String> = open.err().map(|error| format!("{error:#}"));
        let text: String = refusal.unwrap_or_default();
        let named: String = dir.path().display().to_string();
        assert!(
            text.contains("can be written by other users") && text.contains(&named),
            "a folder with mode 0777 was not refused with its name: {text:?}"
        );

        folder(0o1777);
        assert!(
            super::hold_member_key(Some(&state)).is_ok(),
            "a folder with the sticky bit (mode 1777) was refused"
        );
        let private = dir.path().join("private.json");
        folder(0o700);
        assert!(
            super::hold_member_key(Some(&private)).is_ok(),
            "a private folder (mode 0700) was refused"
        );
    }

    /// The lock files and the temporary file of the run counter are opened without following a link, as the key
    /// file is: a link that is planted at one of those paths must not make a start lock, write or cut the file
    /// that it points to. Each case is its own state path, with a target that must stay as it was.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_lock_files_and_the_temporary_run_file_are_not_opened_through_a_link() {
        use std::os::unix::fs::{PermissionsExt as _, symlink};
        let dir = TempDir::new("habilis-lock-links");
        let planted = |name: &str| {
            let state = dir.path().join(format!("{name}.json"));
            let target = dir.path().join(format!("{name}.target"));
            fs::write(&target, b"untouched").expect("a target file");
            fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).expect("a mode");
            (state, target)
        };

        let (lock_state, lock_target) = planted("key-lock");
        symlink(&lock_target, lock_state.with_extension("key.lock"))
            .expect("a link at the key lock");
        assert!(
            super::hold_member_key(Some(&lock_state)).is_err(),
            "the key lock was opened through a link"
        );

        let (run_state, run_target) = planted("run-lock");
        symlink(&run_target, run_state.with_extension("run.lock")).expect("a link at the run lock");
        assert!(
            super::next_run(
                Some(&run_state),
                false,
                &super::NEVER_CANCELLED,
                super::clock::unix_micros()
            )
            .is_err(),
            "the run lock was opened through a link"
        );

        let (tmp_state, tmp_target) = planted("run-tmp");
        symlink(&tmp_target, tmp_state.with_extension("run.tmp"))
            .expect("a link at the temporary file");
        assert!(
            super::next_run(
                Some(&tmp_state),
                false,
                &super::NEVER_CANCELLED,
                super::clock::unix_micros()
            )
            .is_err(),
            "the temporary run file was opened through a link"
        );
        assert_eq!(
            fs::read(&tmp_target).expect("the target"),
            b"untouched",
            "the counter was written through a link to its target"
        );
    }

    /// A state folder that the group can write is refused like one that others can write, unless it has the
    /// sticky bit. Another member of that group can unlink or rename the key file, the run file and the lock. A
    /// trusted group cannot be known (the members of a group come from several sources, and the primary group of
    /// a user is not in the list), and there is no setting for it: one rule. A folder at mode 0775 needs `chmod g-w`.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_state_folder_that_the_group_can_write_without_the_sticky_bit_is_refused() {
        let me = 501;
        for mode in [0o770, 0o775, 0o720, 0o2775] {
            assert!(
                super::state_folder_problem(mode, me, me).is_some(),
                "a folder of mode {mode:o} that the group can write was accepted"
            );
        }
        for mode in [0o700, 0o755, 0o750, 0o1775, 0o1777] {
            assert_eq!(
                super::state_folder_problem(mode, me, me),
                None,
                "a folder of mode {mode:o} was refused"
            );
        }
    }

    /// A lock file that another user owns, or that is not a regular file, is refused: see `lock_file_problem`.
    /// The check is a pure function of what `fstat` says on the opened file, so it is tested with owners that a
    /// test cannot make with chown.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_lock_file_that_another_user_owns_or_that_is_no_regular_file_is_refused() {
        let (me, other, root) = (501, 4242, 0);

        assert_eq!(
            super::lock_file_problem(true, other, me),
            Some("is owned by another user"),
            "a lock file of another user was accepted"
        );
        assert_eq!(
            super::lock_file_problem(true, root, me),
            Some("is owned by another user"),
            "a lock file of root was accepted"
        );
        assert_eq!(
            super::lock_file_problem(false, me, me),
            Some("is not a regular file"),
            "a lock file that is no regular file was accepted"
        );
        assert_eq!(
            super::lock_file_problem(true, me, me),
            None,
            "a lock file of this user was refused"
        );
    }

    /// A holder of the run lock that writes the counter file all the time does not extend the wait for ever: the
    /// stall bound restarts at each write, so the wait has an absolute cap as well. Here the stall is 1 s and the
    /// cap 3 s, and the holder writes every 200 ms for 12 s: the wait must end with an error at the cap.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_holder_that_keeps_writing_the_run_counter_does_not_extend_the_wait_for_ever() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, mpsc};
        use std::time::Duration;
        let dir = TempDir::new("habilis-run-lock-toucher");
        let state = dir.path().join("session.json");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let holder: fs::File = options
            .open(state.with_extension("run.lock"))
            .expect("the file of the holder");
        holder.lock().expect("the holder takes the lock");
        // the toucher thread and the test share the flag that stops the toucher
        let stop = Arc::new(AtomicBool::new(false));
        let toucher = {
            let (stop, run_path) = (Arc::clone(&stop), state.with_extension("run"));
            thread::spawn(move || {
                let mut count = 0u8;
                while !stop.load(Ordering::Relaxed) && count < 60 {
                    fs::write(&run_path, u64::from(count).to_le_bytes()).expect("a write");
                    count += 1;
                    thread::sleep(Duration::from_millis(200));
                }
            })
        };
        let (done, outcome) = mpsc::channel();
        let waiting = state;
        thread::spawn(move || {
            let refused = super::lock_run_counter_within(
                &waiting,
                Duration::from_secs(1),
                Duration::from_secs(3),
                &super::NEVER_CANCELLED,
            )
            .is_err();
            // the test has stopped waiting when this fails, and then nothing needs the answer
            done.send(refused).expect("the test waits for the answer");
        });
        let refused = outcome.recv_timeout(Duration::from_secs(8));
        stop.store(true, Ordering::Relaxed);
        toucher.join().expect("the toucher ends");
        drop(holder);
        assert_eq!(
            refused,
            Ok(true),
            "a holder that wrote the counter every 200 ms kept the wait going past its cap of 3 s: {refused:?}"
        );
    }

    /// The progress of the counter is read without following a link: another user can create `.run` as a link to a
    /// file that it touches each second, in a root-owned sticky folder. The link itself does not move, so the stall
    /// bound ends the wait.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_progress_of_the_run_counter_is_not_read_through_a_link() {
        use std::os::unix::fs::symlink;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, mpsc};
        use std::time::Duration;
        let dir = TempDir::new("habilis-run-lock-link");
        let state = dir.path().join("session.json");
        let target = dir.path().join("touched");
        fs::write(&target, 1u64.to_le_bytes()).expect("a target");
        symlink(&target, state.with_extension("run")).expect("a link at the run path");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let holder: fs::File = options
            .open(state.with_extension("run.lock"))
            .expect("the file of the holder");
        holder.lock().expect("the holder takes the lock");
        // the toucher thread and the test share the flag that stops the toucher
        let stop = Arc::new(AtomicBool::new(false));
        let toucher = {
            let (stop, target) = (Arc::clone(&stop), target);
            thread::spawn(move || {
                let mut count = 0u8;
                while !stop.load(Ordering::Relaxed) && count < 60 {
                    fs::write(&target, u64::from(count).to_le_bytes()).expect("a write");
                    count += 1;
                    thread::sleep(Duration::from_millis(200));
                }
            })
        };
        let (done, outcome) = mpsc::channel();
        let waiting = state;
        thread::spawn(move || {
            let refused = super::lock_run_counter_within(
                &waiting,
                Duration::from_secs(1),
                Duration::from_secs(30),
                &super::NEVER_CANCELLED,
            )
            .is_err();
            // the test has stopped waiting when this fails, and then nothing needs the answer
            done.send(refused).expect("the test waits for the answer");
        });
        let refused = outcome.recv_timeout(Duration::from_secs(6));
        stop.store(true, Ordering::Relaxed);
        toucher.join().expect("the toucher ends");
        drop(holder);
        assert_eq!(
            refused,
            Ok(true),
            "the touches of the target of a link kept the wait going: {refused:?}"
        );
    }

    /// The run lock does not wait for ever. Another holder that keeps `<state>.run.lock` (in a sticky folder, a
    /// user who made the file first and locked it) must not block the start: the lock is tried again for a short
    /// time, as the key lock is, and then the start fails and names the file.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_run_lock_that_another_holder_keeps_does_not_block_the_start_for_ever() {
        use std::sync::mpsc;
        use std::time::Duration;
        let dir = TempDir::new("habilis-run-lock-held");
        let state = dir.path().join("session.json");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let holder: fs::File = options
            .open(state.with_extension("run.lock"))
            .expect("the file of the holder");
        holder.lock().expect("the holder takes the lock");
        let (done, outcome) = mpsc::channel();
        thread::spawn(move || {
            let refused = super::next_run(
                Some(&state),
                false,
                &super::NEVER_CANCELLED,
                super::clock::unix_micros(),
            )
            .is_err();
            // the test has stopped waiting when this fails, and then nothing needs the answer
            done.send(refused).expect("the test waits for the answer");
        });
        let refused = outcome.recv_timeout(Duration::from_secs(5));
        assert_eq!(
            refused,
            Ok(true),
            "the start did not end in an error within 5 s while another holder kept the run lock: {refused:?}"
        );
        drop(holder);
    }

    /// A state folder that another user owns is refused, whatever its mode: its owner can unlink or rename the
    /// key file, the run file and the lock. The owner may be the user who starts the node, or root (the owner of
    /// `/tmp`, whose sticky bit protects the files of the others). The check is a pure function of the mode, the
    /// owner and the user, so it is tested with owners that a test cannot make with chown.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_state_folder_that_another_user_owns_is_refused_whatever_its_mode() {
        let (me, other, root) = (501, 4242, 0);

        assert_eq!(
            super::state_folder_problem(0o755, other, me),
            Some("is owned by another user"),
            "a folder of another user at mode 0755 was accepted"
        );
        assert_eq!(
            super::state_folder_problem(0o700, other, me),
            Some("is owned by another user"),
            "a folder of another user at mode 0700 was accepted"
        );
        assert_eq!(
            super::state_folder_problem(0o1777, other, me),
            Some("is owned by another user"),
            "a sticky folder of another user was accepted: its owner can remove our files"
        );
        assert_eq!(
            super::state_folder_problem(0o755, me, me),
            None,
            "a folder of this user was refused"
        );
        assert_eq!(
            super::state_folder_problem(0o1777, root, me),
            None,
            "the sticky folder of root (as /tmp) was refused"
        );
        assert_eq!(
            super::state_folder_problem(0o777, me, me),
            Some("can be written by other users (its group or the others) and has no sticky bit"),
            "a folder that others can write was accepted"
        );
    }

    /// A target with no files keeps no member key, no run count and no lock: each start is run 1, whatever
    /// the state path, and the start takes no lock. This is the coverage of the fallback that the tests of the
    /// key files, which need a file system, give up on such a target.
    #[cfg(not(all(unix, feature = "host")))]
    #[test]
    fn a_target_with_no_files_has_no_member_key_and_starts_at_run_1() {
        let dir = TempDir::new("habilis-no-files");
        let state = dir.path().join("session.json");
        assert_eq!(
            super::next_run(
                Some(&state),
                false,
                &super::NEVER_CANCELLED,
                super::clock::unix_micros()
            )
            .expect("run"),
            1,
            "the first start is run 1"
        );
        assert_eq!(
            super::next_run(
                Some(&state),
                false,
                &super::NEVER_CANCELLED,
                super::clock::unix_micros()
            )
            .expect("run"),
            1,
            "with no counter file the second start is run 1 as well"
        );
        assert!(
            super::member_key(Some(&state)).expect("keys").is_none(),
            "a target with no files keeps no member key"
        );
        assert!(
            super::hold_member_key(Some(&state))
                .expect("no lock")
                .is_none(),
            "a target with no files takes no lock"
        );
    }

    /// A restarted member keeps its identity: the same state file gives the same key, and a
    /// missing file gives a new one.
    #[test]
    fn a_restart_keeps_its_identity() {
        let dir = TempDir::new("habilis-identity");
        let state = dir.path().join("session.json");
        let first = super::load_or_create_identity(Some(&state)).expect("first start");
        let second = super::load_or_create_identity(Some(&state)).expect("restart");
        assert_eq!(
            first.author_key(),
            second.author_key(),
            "the restart keeps the key"
        );
        let fresh = super::load_or_create_identity(None).expect("no state file");
        assert_ne!(
            fresh.author_key(),
            first.author_key(),
            "no file means a new key"
        );
    }

    /// The run of a start is the clock, or 1 more than the last run when the clock is not past it: it rises at
    /// each start, and a clock that went back cannot lower it.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_run_number_rises_at_each_start() {
        let dir = TempDir::new("habilis-run-number");
        let state = dir.path().join("session.json");
        let start = |clock: u64| {
            super::next_run(Some(&state), false, &super::NEVER_CANCELLED, Some(clock))
                .expect("a run number")
        };
        let now: u64 = 1_800_000_000_000_000;
        assert_eq!(start(now), now, "a first start takes the clock");
        assert_eq!(start(now), now + 1, "2 starts at 1 clock value have 2 runs");
        assert_eq!(
            start(now - 5_000_000),
            now + 2,
            "a clock that went back does not lower the run"
        );
        assert_eq!(
            start(now + 5_000_000),
            now + 5_000_000,
            "a later clock is the run"
        );
        assert_eq!(
            super::next_run(None, false, &super::NEVER_CANCELLED, Some(now))
                .expect("no state file"),
            1,
            "no file means run 1"
        );
    }

    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_clock_that_a_run_cannot_hold_counts_as_no_clock() {
        assert_eq!(super::run_after(7, None), 8, "a clock before 1970");
        assert_eq!(
            super::run_after(7, Some(u64::MAX)),
            8,
            "a clock past the largest run"
        );
    }

    /// A copy of the state on a computer whose clock is far ahead has a run that a right clock does not pass for
    /// a long time. A restart of that copy still counts up, and a start with a right clock has the older run.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_run_from_a_clock_far_ahead_still_counts_up_and_beats_a_right_clock() {
        let now: u64 = 1_800_000_000_000_000;
        let far_ahead = now + 1_000_000_000_000;
        assert_eq!(
            super::run_after(far_ahead, Some(now)),
            far_ahead + 1,
            "it counts up"
        );
        assert!(
            super::run_after(now - 1_000_000, Some(now)) < far_ahead,
            "a right clock is behind it"
        );
    }

    #[cfg(all(unix, feature = "host"))]
    fn a_second_ago() -> u64 {
        use crate::util::clock;
        let millis = clock::unix_millis();
        millis.saturating_sub(1000).saturating_mul(1000)
    }

    /// Peers hold the run of an earlier start, and both records of it are gone: the next start is still above
    /// it, because the count restarts from the clock in the unit of the runs.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_with_no_record_of_its_run_is_above_an_earlier_start() {
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "run counter file is unreadable",
        );
        let dir = TempDir::new("habilis-run-no-record");
        let state = dir.path().join("session.json");
        drop(super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("the first start"));
        fs::remove_file(state.with_extension("run")).expect("the run file is deleted");
        let key_file: fs::File = fs::OpenOptions::new()
            .write(true)
            .open(state.with_extension("key"))
            .expect("the key file opens");
        key_file
            .set_len(40)
            .expect("the key file loses its last run");
        let held_by_peers = a_second_ago();

        let next = super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("the next start");

        assert!(
            next.run > held_by_peers,
            "the run {} is below the run {held_by_peers} that peers hold",
            next.run
        );
    }

    /// The run number is a JSON integer in `JavaScript` too, so the counter stops at 2^53 - 1: a counter at the bound gives the
    /// bound again, never a run that a reader refuses. No run writes a larger counter, so a file that holds one (the end of a
    /// `u64`) is not read as a counter.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_run_number_stops_at_the_bound_of_a_json_integer() {
        let guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-run-bound");
        let state = dir.path().join("session.json");
        for held in [MAX_SAFE_INTEGER - 1, MAX_SAFE_INTEGER] {
            fs::write(state.with_extension("run"), held.to_le_bytes()).expect("a counter file");

            let run = super::next_run(
                Some(&state),
                false,
                &super::NEVER_CANCELLED,
                super::clock::unix_micros(),
            )
            .expect("a run number");

            assert_eq!(run, MAX_SAFE_INTEGER, "a counter at {held} gives the bound");
        }
        guard.expect_warn(
            "habilis_network::lifecycle",
            "run counter file is unreadable",
        );
        fs::write(state.with_extension("run"), u64::MAX.to_le_bytes()).expect("a counter file");

        let run = super::next_run(Some(&state), false, &super::NEVER_CANCELLED, Some(42))
            .expect("a run number");

        assert_eq!(run, 42, "the count restarts from the clock");
    }

    // The check of the start refuses such a file first. A file that came there after the check gets no new key either.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_key_file_that_no_run_wrote_is_not_replaced() {
        use std::os::unix::fs::PermissionsExt as _;

        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-foreign-key");
        let state = dir.path().join("session.json");
        let key = state.with_extension("key");
        fs::write(&key, "keep me\n").expect("a file that no run wrote");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private file");

        let loaded = super::load_or_create_identity(Some(&state));

        let Err(error) = loaded else {
            panic!("a file that no run wrote is taken as a key");
        };
        assert!(
            error.to_string().contains("a start replaces only a file"),
            "{error:#}"
        );
        assert_eq!(
            fs::read(&key).expect("the file is there"),
            b"keep me\n",
            "the file changed"
        );
    }

    // A counter goes into the key file only after the load took the file.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_on_a_key_file_that_no_run_wrote_writes_no_run_into_it() {
        use std::os::unix::fs::PermissionsExt as _;

        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-foreign-key-run");
        let state = dir.path().join("session.json");
        let key = state.with_extension("key");
        let words = "keep me: a file that no run wrote, and longer than a key file\n";
        fs::write(&key, words).expect("a file that no run wrote");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private file");

        let Err(refused) = super::run_keys(Some(&state), &super::NEVER_CANCELLED) else {
            panic!("a file that no run wrote is taken as a key");
        };
        assert!(
            refused.to_string().contains("a start replaces only a file"),
            "{refused:#}"
        );
        assert_eq!(
            fs::read(&key).expect("the file is there"),
            words.as_bytes(),
            "the file changed"
        );
    }

    /// A key file that another user could have planted or read is not loaded: its seed would become the
    /// identity of this member. A file of mode 0600, owned by this user, is the one that this code wrote.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_key_file_that_others_can_read_or_a_link_is_not_loaded() {
        use std::os::unix::fs::{PermissionsExt as _, symlink};
        let dir = TempDir::new("habilis-key-trust");
        let state = dir.path().join("session.json");
        let key = state.with_extension("key");
        let mut written = [0u8; 40];
        written[..32].fill(7);
        fs::write(&key, written).expect("a key file");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).expect("a loose mode");
        let Err(loose) = super::load_or_create_identity(Some(&state)) else {
            panic!("a key file that group and others can read was loaded");
        };
        assert!(
            loose.to_string().contains("group or others can access it"),
            "{loose:#}"
        );

        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private mode");
        let private = super::load_or_create_identity(Some(&state)).expect("a private file loads");
        assert_eq!(
            private.seed().as_slice(),
            &[7u8; 32],
            "the seed of a trusted file is the identity"
        );

        fs::remove_file(&key).expect("remove the file");
        let target = dir.path().join("elsewhere.key");
        let mut of_a_run = [0u8; 40];
        of_a_run[..32].fill(9);
        fs::write(&target, of_a_run).expect("a target file");
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).expect("a private mode");
        symlink(&target, &key).expect("a link in place of the key file");
        let Err(linked) = super::load_or_create_identity(Some(&state)) else {
            panic!("a link in place of the key file was followed");
        };
        assert!(linked.to_string().contains("it is a link"), "{linked:#}");
    }

    /// The last run that the key file names is read from the bytes 40 to 48, and a file that is shorter names
    /// none. The seed in the first 32 bytes is not needed to read it.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_last_run_is_read_from_the_bytes_40_to_48_of_the_key_file() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = TempDir::new("habilis-last-run");
        let key = dir.path().join("session.key");
        let mut named = vec![7u8; 40];
        named.extend_from_slice(&41u64.to_le_bytes());
        fs::write(&key, &named).expect("a key file with a run");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private mode");
        assert_eq!(
            super::last_recorded_run_in(&key),
            Some(41),
            "the run is named"
        );
        fs::write(&key, &named[..47]).expect("a key file one byte short");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private mode");
        assert_eq!(
            super::last_recorded_run_in(&key),
            None,
            "a file that is one byte short names no run"
        );
        fs::write(&key, [7u8; 40]).expect("a key file with no run");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private mode");
        assert_eq!(super::last_recorded_run_in(&key), None, "no run is named");
    }

    /// A key path that is a FIFO with no writer must be refused, not waited for: a read-only open of such a
    /// FIFO blocks until a writer comes, and the start would hang a worker of the runtime before the check of
    /// the file type could run. The load runs on its own thread so that a hang fails the test and not the run.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_key_path_that_is_a_fifo_with_no_writer_is_refused_and_does_not_block() {
        use std::sync::mpsc;
        use std::time::Duration;
        let dir = TempDir::new("habilis-key-fifo");
        let state = dir.path().join("session.json");
        let made: process::ExitStatus = process::Command::new("mkfifo")
            .arg(state.with_extension("key"))
            .status()
            .expect("mkfifo runs");
        assert!(made.success(), "a FIFO at the key path");
        let (done, outcome) = mpsc::channel();
        thread::spawn(move || {
            let refused = super::load_or_create_identity(Some(&state)).is_err();
            // the test has stopped waiting when this fails, and then nothing needs the answer
            done.send(refused).expect("the test waits for the answer");
        });
        let refused = outcome.recv_timeout(Duration::from_secs(2));
        assert_eq!(
            refused,
            Ok(true),
            "the load of a FIFO key path did not end in an error within 2 s: {refused:?}"
        );
    }

    /// The checks of the key file are on the open file, and the open does not follow a link: a link that is
    /// put at the path after a path check cannot make the write go to its target, and a file that others can
    /// read is not written over.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_key_file_is_opened_without_following_a_link_and_checked_on_the_open_file() {
        use std::os::unix::fs::{PermissionsExt as _, symlink};
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "the last run could not be recorded",
        );
        let dir = TempDir::new("habilis-key-toctou");
        let key = dir.path().join("session.key");
        let target = dir.path().join("elsewhere");
        fs::write(&target, b"untouched").expect("a target file");
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).expect("a private mode");
        symlink(&target, &key).expect("a link in place of the key file");

        let written = super::write_key_file(&key, &[1u8; 32]);
        super::record_last_run(&key.with_extension("json"), 9);

        assert!(
            written.is_err(),
            "the write followed a link at the key path"
        );
        assert_eq!(
            fs::read(&target).expect("the target"),
            b"untouched",
            "a write went through the link to its target"
        );

        fs::remove_file(&key).expect("remove the link");
        fs::write(&key, b"old").expect("a wide file");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).expect("a loose mode");
        let over_wide = super::write_key_file(&key, &[2u8; 32]);
        assert!(
            over_wide.is_err(),
            "a key file that others can read was written over"
        );
        assert_eq!(
            fs::read(&key).expect("the file"),
            b"old",
            "the file changed"
        );
    }

    /// Two starts that share a state path each get their own run: the read of the counter and the write
    /// of the next one are one step under a lock, so no two starts publish one run.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn starts_that_share_a_state_path_get_distinct_runs() {
        let dir = TempDir::new("habilis-run-race");
        let state = dir.path().join("session.json");
        let starts = 8;
        let rounds = 40;
        let mut runs: Vec<u64> = Vec::new();
        thread::scope(|scope| {
            let handles: Vec<_> = (0..starts)
                .map(|_| {
                    scope.spawn(|| {
                        let own: Vec<u64> = (0..rounds)
                            .map(|_| {
                                super::next_run(
                                    Some(&state),
                                    false,
                                    &super::NEVER_CANCELLED,
                                    super::clock::unix_micros(),
                                )
                                .expect("a run number")
                            })
                            .collect();
                        own
                    })
                })
                .collect();
            for handle in handles {
                runs.extend(handle.join().expect("a start"));
            }
        });
        let total = runs.len();
        runs.sort_unstable();
        runs.dedup();
        assert_eq!(
            runs.len(),
            total,
            "two starts of one state path published one run: peers would keep different sessions"
        );
    }

    /// The member key file keeps the last run too. When the counter file is lost a second time, after the
    /// clock went back, the clock alone would give a run below the one that peers hold: the key file is
    /// the second record, and the new run is above the last run that it names.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_lost_counter_does_not_go_below_the_last_run_that_the_key_file_names() {
        use std::os::unix::fs::PermissionsExt as _;
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "run counter file is unreadable",
        );
        let dir = TempDir::new("habilis-run-twice-lost");
        let state = dir.path().join("session.json");
        let key = state.with_extension("key");
        let ahead_of_the_clock: u64 = 8_000_000_000_000_000;
        let mut bytes = vec![7u8; 32];
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&ahead_of_the_clock.to_le_bytes());
        fs::write(&key, bytes).expect("a key file that names a last run");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("a private mode");

        let run = super::next_run(
            Some(&state),
            true,
            &super::NEVER_CANCELLED,
            super::clock::unix_micros(),
        )
        .expect("a run number");

        assert!(
            run > ahead_of_the_clock,
            "the run after a lost counter is {run}, not above the last run of the key file"
        );
    }

    /// The keys of a start whose process has ended: the lock on the member key went with it, so a
    /// later start of the same state path is a restart and not a second live daemon.
    #[cfg(all(unix, feature = "host"))]
    fn ended(keys: RunKeys) -> RunKeys {
        RunKeys {
            key_lock: None,
            ..keys
        }
    }

    /// A restart of `state`, the way the setup takes it: one try of the lock, as the engine makes. A test process
    /// runs other tests that spawn children, and between its fork and its exec a child holds a copy of the lock
    /// file. The lock unlocks when it drops, so that copy does not keep it, and a test that meets a held lock here
    /// has found a fault.
    #[cfg(all(unix, feature = "host"))]
    fn start_again(state: &Path) -> anyhow::Result<RunKeys> {
        let key_lock = super::hold_member_key(Some(state))?;
        super::run_keys_holding(Some(state), key_lock, &super::NEVER_CANCELLED)
    }

    /// Each start records its run in the key file, beside the counter file.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn each_start_records_its_run_in_the_key_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-run-recorded");
            let state = dir.path().join("session.json");
            let first = ended(
                super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("the first start"),
            );
            let stored = store_a_run_ahead(&state, first.run);
            let second = start_again(&state).expect("the second start");

            let bytes = fs::read(state.with_extension("key")).expect("the key file");
            let named = bytes
                .get(40..48)
                .and_then(|tail| <[u8; 8]>::try_from(tail).ok())
                .map(u64::from_le_bytes);

            assert_eq!(
                second.run,
                stored + 1,
                "the second start takes the next run"
            );
            assert_eq!(named, Some(second.run), "the key file names the last run");
        });
    }

    /// The wait for the run lock holds no thread of the runtime: while another start keeps the lock for 700 ms, a
    /// ticker on the same current-thread runtime keeps running. A blocking sleep on the runtime thread (up to 30 s)
    /// would stop every timer of a daemon that starts in the same process.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_wait_for_the_run_lock_does_not_stop_the_runtime() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use std::fs;
            use std::sync::Arc;
            use std::sync::atomic::{AtomicUsize, Ordering};
            use std::time::Duration;
            use tokio::task;
            let dir = TempDir::new("habilis-run-lock-runtime");
            let state = dir.path().join("session.json");
            let mut options = fs::OpenOptions::new();
            options.write(true).create(true).truncate(false);
            let holder: fs::File = options
                .open(state.with_extension("run.lock"))
                .expect("the file of the holder");
            holder.lock().expect("the holder takes the lock");
            let releaser = thread::spawn(move || {
                thread::sleep(Duration::from_millis(700));
                drop(holder);
            });
            // the test and the ticker task share the count
            let ticks = Arc::new(AtomicUsize::new(0));
            let ticker = {
                let ticks = Arc::clone(&ticks);
                tokio::spawn(async move {
                    loop {
                        time::sleep(Duration::from_millis(20)).await;
                        ticks.fetch_add(1, Ordering::Relaxed);
                    }
                })
            };
            // let the ticker start
            task::yield_now().await;

            let keys = super::run_keys_off_the_runtime(Some(state), None).await;

            ticker.abort();
            releaser.join().expect("the holder ends");
            assert!(
                keys.is_ok(),
                "the start did not get the lock after the holder let go"
            );
            let seen = ticks.load(Ordering::Relaxed);
            assert!(
                seen >= 10,
                "the wait for the run lock stopped the runtime: the ticker ran {seen} times in 700 ms"
            );
        });
    }

    /// A setup that is cancelled while it waits for the run lock leaves nothing behind: the worker that waits stops
    /// at its next step. Else it keeps the member key lock that it holds, and when the holder lets go it takes the run
    /// lock and writes the run counter of a start that does not exist.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_cancelled_wait_for_the_run_lock_writes_no_run_counter() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use std::fs;
            use std::time::Duration;
            let dir = TempDir::new("habilis-run-lock-cancel");
            let state = dir.path().join("session.json");
            let mut options = fs::OpenOptions::new();
            options.write(true).create(true).truncate(false);
            let holder: fs::File = options
                .open(state.with_extension("run.lock"))
                .expect("the file of the holder");
            holder.lock().expect("the holder takes the lock");
            let start = tokio::spawn(super::run_keys_off_the_runtime(Some(state.clone()), None));
            time::sleep(Duration::from_millis(150)).await;

            start.abort();
            time::sleep(Duration::from_millis(150)).await;
            drop(holder);
            time::sleep(Duration::from_millis(500)).await;

            assert!(
                !state.with_extension("run").exists(),
                "the cancelled start took the run lock when the holder let go, and wrote a run counter"
            );
        });
    }

    /// A start that is cancelled before the lock is free writes no run counter either. The wait reads the flag
    /// only where it sleeps, so a lock that nobody holds is taken at the first try and the flag is never read.
    /// The run counter of a start that does not exist is then written, and the next real start skips a number.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_cancelled_start_that_finds_the_run_lock_free_writes_no_run_counter() {
        use std::sync::atomic::AtomicBool;
        let dir = TempDir::new("habilis-run-lock-cancel-free");
        let state = dir.path().join("session.json");
        let cancelled = AtomicBool::new(true);

        let run = super::next_run(Some(&state), false, &cancelled, super::clock::unix_micros());

        assert!(
            run.is_err(),
            "a cancelled start counted a run on a free lock, and the run it counted is {run:?}"
        );
        assert!(
            !state.with_extension("run").exists(),
            "the cancelled start wrote the counter file, so the next real start skips a number"
        );
    }

    /// A daemon that the CLI started with no state file keeps its member key and counts its run on, in the
    /// default state path of its mesh, when the setup asks for it. Without the flag the keys stay ephemeral,
    /// and an explicit state file wins over the default.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_restart_with_no_state_file_keeps_its_member_key_in_the_default_state_path() {
        use crate::protocol::{MeshId, Nickname};
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-default-state");
            let base = dir.path();
            let (mesh, author) = (MeshId::from("test"), Nickname::from("alice"));
            let explicit = dir.path().join("explicit.json");

            let path = |state: Option<&Path>, on: bool| {
                super::keys_state_path(state, Some(base), &mesh, &author, on).expect("a state path")
            };
            let default = path(None, true).expect("the flag asks for the default state path");
            let first = ended(
                super::run_keys(Some(&default), &super::NEVER_CANCELLED).expect("the first start"),
            );
            let stored = store_a_run_ahead(&default, first.run);
            let second = start_again(&default).expect("the restart");

            assert!(
                default.starts_with(base),
                "the default path is under the runtime base"
            );
            assert_eq!(
                member_of(&first),
                member_of(&second),
                "the restart made a new member key"
            );
            assert_eq!(second.run, stored + 1, "the run counts on");
            assert!(path(None, false).is_none(), "no flag keeps ephemeral keys");
            assert_eq!(
                path(Some(&explicit), true).as_deref(),
                Some(explicit.as_path()),
                "an explicit state file wins"
            );
        });
    }

    /// The run counter file is read like the key file: no link is followed, a file that is not a regular file is
    /// refused, and no more than 16 bytes are read. In a folder that other users can write but cannot unlink
    /// from (the sticky bit, as on `/tmp`), another user can create our `.run` name first: as a link to a device
    /// that never ends, the read grew memory for ever, and as a FIFO with no writer the open waited for ever while
    /// the run lock was held.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_run_file_is_read_like_the_key_file() {
        use std::os::unix::fs::symlink;
        use std::sync::mpsc;
        use std::time::Duration;
        let dir = TempDir::new("habilis-run-read");

        let target = dir.path().join("elsewhere");
        fs::write(&target, 99u64.to_le_bytes()).expect("a target with a counter");
        let link = dir.path().join("link.run");
        symlink(&target, &link).expect("a link at the run path");
        assert!(
            super::read_run_file(&link).is_err(),
            "the run file was read through a link"
        );

        let long = dir.path().join("long.run");
        fs::write(&long, vec![7u8; 1 << 20]).expect("a long file");
        let bytes = super::read_run_file(&long).unwrap_or_default();
        assert!(
            bytes.len() <= 16,
            "{} bytes of a long run file were read",
            bytes.len()
        );

        let whole = dir.path().join("whole.run");
        fs::write(&whole, 5u64.to_le_bytes()).expect("a counter file");
        assert_eq!(
            super::read_run_file(&whole).expect("a regular counter file"),
            5u64.to_le_bytes(),
            "a regular counter file of 8 bytes is read whole"
        );

        let fifo = dir.path().join("fifo.run");
        let made: process::ExitStatus = process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("mkfifo runs");
        assert!(made.success(), "a FIFO at the run path");
        let (done, outcome) = mpsc::channel();
        thread::spawn(move || {
            let refused = super::read_run_file(&fifo).is_err();
            // the test has stopped waiting when this fails, and then nothing needs the answer
            done.send(refused).expect("the test waits for the answer");
        });
        let refused = outcome.recv_timeout(Duration::from_secs(2));
        assert_eq!(
            refused,
            Ok(true),
            "the read of a FIFO run file did not end in an error within 2 s: {refused:?}"
        );
    }

    /// A counter file that a crash cut short must not restart the count at 1: a peer that kept a
    /// higher run would refuse the live session. The next run then starts above any count of starts.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_cut_short_counter_file_does_not_restart_the_count() {
        use std::os::unix::fs::PermissionsExt as _;
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "run counter file is unreadable",
        );
        let dir = TempDir::new("habilis-run-cut");
        let state = dir.path().join("session.json");
        fs::write(state.with_extension("run"), b"").expect("a cut short file");
        let run = super::next_run(
            Some(&state),
            false,
            &super::NEVER_CANCELLED,
            super::clock::unix_micros(),
        )
        .expect("a run number");
        assert!(
            run > 1_000_000_000,
            "the run after a cut short file is {run}"
        );
        let mode: u32 = fs::metadata(state.with_extension("run"))
            .expect("the file")
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "the counter file is private, like the key file"
        );
        assert!(
            !state.with_extension("run.tmp").exists(),
            "no temp file stays"
        );
    }

    /// A member whose run file is deleted keeps its member key. Peers hold the proof of its old
    /// session with a high run, and they refuse a proof of run 1 as a late copy, so the member would
    /// be admitted with no proof and its nickname would be free for a forger. The count restarts from
    /// the clock then, which is above any count of starts.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_member_whose_run_file_is_deleted_restarts_from_the_clock() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn(
            "habilis_network::lifecycle",
            "run counter file is unreadable",
        );
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-run-deleted");
            let state = dir.path().join("session.json");
            let first = ended(
                super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("the first start"),
            );
            let second = ended(start_again(&state).expect("the second start"));
            assert!(second.run > first.run, "each start has a later run");
            fs::remove_file(state.with_extension("run")).expect("the run file is deleted");

            let before = super::clock::unix_micros().expect("a clock after 1970");
            let third = start_again(&state).expect("the start after the deletion");

            assert!(
                third.run >= before && third.run > second.run,
                "the run after a deleted file is {}, below the runs that peers hold",
                third.run
            );
        });
    }

    /// A first start has no run file and no member key: its run is the clock, with no warning.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_first_start_with_no_files_takes_the_clock() {
        let dir = TempDir::new("habilis-run-first");
        let state = dir.path().join("session.json");
        let first =
            super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("the first start");
        assert!(
            first.run >= a_second_ago(),
            "a new member starts at the clock"
        );
    }

    /// An agent is updated while its key file is on disk: the file of a release up to 0.9.5 holds the start time of an
    /// owner process between the seed and the last run, and the start after the update is the same member.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_key_file_with_an_owner_time_gives_the_same_member() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-old-key-file");
        let state = dir.path().join("session.json");
        let made =
            ended(super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start"));
        let mut old_layout = fs::read(state.with_extension("key")).expect("the key file");
        old_layout[32..40].copy_from_slice(&1_700_000_123_u64.to_le_bytes());
        fs::write(state.with_extension("key"), &old_layout).expect("the old layout");

        let stored = store_a_run_ahead(&state, made.run);
        let next = ended(start_again(&state).expect("the start after the update"));

        assert_eq!(
            member_of(&made),
            member_of(&next),
            "an old key file is another member"
        );
        assert_eq!(next.run, stored + 1, "and the run goes on");
    }

    /// The member key survives a restart and the session key does not: the session key signs the
    /// frames of the run, and a restart that kept it would sign as the old run.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_restart_keeps_the_member_key_and_changes_the_session_key() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-run-keys");
            let state = dir.path().join("session.json");
            let first =
                ended(super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start"));
            let stored = store_a_run_ahead(&state, first.run);
            let second = start_again(&state).expect("restart");
            assert_eq!(
                member_of(&first),
                member_of(&second),
                "the restart keeps the member key"
            );
            assert_ne!(
                first.session.author_key(),
                second.session.author_key(),
                "the restart makes a new session key"
            );
            assert_ne!(
                first.session.author_key(),
                member_of(&first),
                "the session key is not the member key"
            );
            assert_eq!(second.run, stored + 1, "each start takes the next run");
        });
    }

    /// Two live daemons cannot be one member: the second start of a state path that a live start
    /// holds fails, and says which path and the way out. Today it reads the same member key and
    /// takes the next run, so a peer drops the first session as an older run of the same member.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_second_start_on_a_state_path_that_a_live_start_holds_fails() {
        let dir = TempDir::new("habilis-key-lock");
        let state = dir.path().join("held.json");
        let first = super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start");
        let refused = super::run_keys(Some(&state), &super::NEVER_CANCELLED);
        let error = refused.expect_err("a second live start of one state path is refused");
        let text = format!("{error:#}");
        let key_file = state.with_extension("key").display().to_string();
        assert!(
            text.contains(&key_file) && text.contains("use another --state-file"),
            "the error names the key file and the way out: {text}"
        );
        assert!(
            !text.contains("another nickname"),
            "a named state file is the same file under another nickname: {text}"
        );
        drop(first);
    }

    /// A state file whose folder does not exist is refused with the folder named: nothing makes the folder, and the
    /// error of the lock file that cannot be opened does not say what is wrong.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_state_file_in_a_folder_that_does_not_exist_names_the_folder() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-key-lock-no-folder-{}", process::id()));
        drop(fs::remove_dir_all(&dir));
        let missing = dir.join("not-made");
        let state = missing.join("session.json");

        let refused = super::hold_member_key(Some(&state));

        let error = refused.expect_err("a state file in a missing folder is refused");
        let text = format!("{error:#}");
        assert!(
            text.contains("the folder of the state file does not exist")
                && text.contains(&missing.display().to_string()),
            "the error names the missing folder: {text}"
        );
        assert!(!missing.exists(), "nothing makes the folder");
    }

    /// A start that meets a live holder is refused at once, with no wait. A restart after a leave meets no
    /// holder, because the leave waits for the daemon to end.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_meets_a_live_holder_is_refused_at_once() {
        use std::time::Instant;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-key-lock-once");
        let state = dir.path().join("once.json");
        let holder = super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start");

        let started = Instant::now();
        let second = super::hold_member_key(Some(&state));
        let waited = started.elapsed();
        drop(holder);

        let error = second.expect_err("a live holder refuses the second start");
        assert!(
            format!("{error:#}").contains("another daemon still runs"),
            "the refusal names the holder: {error:#}"
        );
        assert!(
            waited < Duration::from_millis(250),
            "the refusal comes at once: {waited:?}"
        );
    }

    /// A start that meets a live holder learns who holds the key: the refusal names the pid of the holder, as
    /// the refusal of the daemon lock does. The holder writes its pid into the lock file once it has the lock.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_meets_a_live_holder_names_its_pid() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-key-lock-pid");
        let state = dir.path().join("pid.json");
        let holder = super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start");

        let second = super::hold_member_key(Some(&state));
        drop(holder);

        let error = second.expect_err("a live holder refuses the second start");
        let text = format!("{error:#}");
        assert!(
            text.contains(&format!("(pid {})", process::id())),
            "the refusal names the pid of the holder: {text}"
        );
    }

    /// A lock file that holds the line of an earlier holder, or no line yet (the holder has the lock and has not
    /// written), is never read as the pid of a live process: the refusal says `unknown`.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_meets_a_holder_with_no_current_record_says_unknown() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-key-lock-stale");
        let state = dir.path().join("stale.json");
        let lock_path = super::key_lock_path(&state);
        let held = super::open_lock(&lock_path).expect("the lock file");
        assert!(
            super::try_lock(&held, &lock_path).expect("a try"),
            "the lock is free"
        );
        for line in ["", "garbage", &format!("{} 1", process::id())] {
            fs::write(&lock_path, line).expect("a line in the lock file");

            let error = super::hold_member_key(Some(&state)).expect_err("the held lock refuses");

            assert!(
                format!("{error:#}").contains("(pid unknown)"),
                "a record that is no live holder says unknown for {line:?}: {error:#}"
            );
        }
        drop(held);
    }

    /// The member key is free when the last holder of its lock drops, even while a copy of the lock
    /// descriptor lives. A child that a test or a daemon spawns holds a copy of every descriptor between
    /// its fork and its exec, and a `flock` belongs to the open file description that the copies share:
    /// a close of the file alone left the lock with the copy, and a restart of the state file in that
    /// moment was refused as "another daemon still runs". A `try_clone` is such a copy.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_member_key_is_free_after_its_lock_drops_while_a_copy_of_the_descriptor_lives() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("habilis-key-lock-copy");
        let state = dir.path().join("copy.json");
        let held = super::hold_member_key(Some(&state))
            .expect("the first start")
            .expect("a state file has a key lock");
        // a copy of the descriptor, as the child of a fork holds it before its exec
        let copy = held
            .file()
            .try_clone()
            .expect("a copy of the lock descriptor");

        drop(held);

        let again = super::hold_member_key(Some(&state));
        assert!(
            again.is_ok(),
            "the restart takes the member key while a copy of the descriptor lives: {again:?}"
        );
        // the copy lives until here, so the restart above ran while it was open
        drop(copy);
    }

    /// Stores a run that is far ahead of the clock as the last run of `state`, and gives it. The next start takes
    /// this number plus 1, so a test knows the run of that start.
    #[cfg(all(unix, feature = "host"))]
    fn store_a_run_ahead(state: &Path, first_run: u64) -> u64 {
        let stored = first_run + 1_000_000_000_000;
        fs::write(state.with_extension("run"), stored.to_le_bytes()).expect("a counter file");
        stored
    }

    /// The lock goes with the daemon: when the holder is dropped (or dies, since the lock is an OS
    /// lock on a descriptor) the next start of the path works and keeps the member key. A child that
    /// the daemon spawned must not keep the lock after the daemon is gone, so the lock file is
    /// opened close-on-exec (the default of Rust): a child that outlives the holder frees the key.
    /// Before its exec the child still holds a copy; the fork-gap test covers that moment.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_after_the_holder_is_gone_works_even_while_a_child_of_it_lives() {
        use std::io::{BufRead, BufReader};
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-key-lock-child");
            let state = dir.path().join("child.json");
            let first =
                super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start");
            let first_member = member_of(&first);
            let stored = store_a_run_ahead(&state, first.run);
            // The child says that it runs: before its exec it still holds a copy of every descriptor of this
            // process, the lock file too, and a holder that is dropped in that gap leaves the lock held for it.
            let mut child: process::Child = process::Command::new("sh")
                .args(["-c", "echo ready; sleep 30"])
                .stdout(process::Stdio::piped())
                .spawn()
                .expect("a child that outlives the holder");
            let mut ready = String::new();
            let pipe = child.stdout.take().expect("a pipe");
            BufRead::read_line(&mut BufReader::new(pipe), &mut ready)
                .expect("the child says that it runs");
            drop(first);
            let second = start_again(&state);
            child.kill().expect("the child is stopped");
            child.wait().expect("the child is reaped");
            let second = second.expect("the child does not keep the lock");
            assert_eq!(
                (member_of(&second), second.run),
                (first_member, stored + 1),
                "the restart keeps the member key and takes the next run"
            );
        });
    }

    /// The test binary runs the fork-gap test again, in a process of its own, with this variable set.
    #[cfg(all(unix, feature = "host"))]
    const FORK_GAP_CHILD: &str = "HABILIS_TEST_FORK_GAP_CHILD";

    /// A restart takes the member key while a child that another thread spawns is between its fork and its exec.
    /// In that gap the child holds a copy of every descriptor of this process, the lock file too. The lock unlocks
    /// when its holder drops, so the copy does not keep it, and the one try of the restart works. Each test of this
    /// binary that spawns a child opens that gap. Here the child stays in the gap for 1 s. The body runs in a process
    /// of its own: the child of a gap holds a copy of every descriptor of its parent, so in the process of the other
    /// tests it would hold the key locks that they take at the same time.
    #[cfg(all(unix, feature = "host"))]
    #[expect(
        unsafe_code,
        reason = "`CommandExt::pre_exec`: only a hook between the fork and the exec keeps the child in that gap"
    )]
    #[test]
    fn a_restart_takes_the_key_while_a_child_holds_a_copy_of_the_lock_until_its_exec() {
        use std::io::{self, Read as _, Write as _};
        use std::os::unix::process::CommandExt as _;
        use std::time::Duration;
        if env::var_os(FORK_GAP_CHILD).is_none() {
            let mut again = process::Command::new(env::current_exe().expect("the test binary"));
            again
                .args([
                    "--exact",
                    "daemon::setup::tests::a_restart_takes_the_key_while_a_child_holds_a_copy_of_the_lock_until_its_exec",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(FORK_GAP_CHILD, "1");
            let output = again.output().expect("run the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "the restart failed in its own process, or the filter matched no test: {stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-key-lock-fork-gap");
            let state = dir.path().join("session.json");
            let first =
                super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("the first start");
            let first_member = member_of(&first);
            let stored = store_a_run_ahead(&state, first.run);
            let (mut forked, mut forked_tx) = io::pipe().expect("a pipe");
            let mut command = process::Command::new("true");
            // SAFETY: the hook makes 1 write and 1 sleep, and touches no lock or allocator of the parent.
            unsafe {
                command.pre_exec(move || {
                    forked_tx.write_all(b"f")?;
                    thread::sleep(Duration::from_secs(1));
                    Ok(())
                });
            }
            let spawner = thread::spawn(move || command.status());
            let mut byte = [0u8; 1];
            forked
                .read_exact(&mut byte)
                .expect("the child says that it forked");

            drop(ended(first));
            let second = start_again(&state);

            let status = spawner.join().expect("the spawner ends");
            assert!(
                status.as_ref().is_ok_and(process::ExitStatus::success),
                "the child runs: {status:?}"
            );
            let second = second.expect("the restart takes the key while the child is in the gap");
            assert_eq!(
                (member_of(&second), second.run),
                (first_member, stored + 1),
                "the restart keeps the member key and takes the next run"
            );
        });
    }

    /// The failure this prevents: a restarted session starts its slices again at version 1. Each
    /// run signs with its own session key, so its slice is a new slot, and a replica that holds
    /// the first run takes the restarted run too.
    #[test]
    fn a_restarted_session_writes_its_slice_under_its_session_key() {
        use crate::daemon::state::RunKeys;
        use crate::doc::{SliceIngest, SliceLimits, SliceStore, worst_frame_overhead};
        use crate::protocol::{Channel, MeshId, Message, MessageBody};
        use crate::testing;
        use crate::util::clock::Instant;
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-restart-actor");
            let state = dir.path().join("session.json");
            let mesh = MeshId::from("💬test");
            let author = testing::nick("alice");
            let write = |keys: &RunKeys, version: u8| {
                let body =
                    MessageBody::try_new(&format!(r#"{{"version":{version},"value":{{}}}}"#))
                        .expect("a slice body");
                Message::new_channel_event(&mesh, &author, body, Channel::State).sign(&keys.session)
            };
            let before = write(
                &super::run_keys(Some(&state), &super::NEVER_CANCELLED).expect("first start"),
                5,
            );
            let after = write(&start_again(&state).expect("restart"), 1);
            let mut replica = SliceStore::new(
                Channel::State,
                SliceLimits::default(),
                worst_frame_overhead(),
            );
            assert!(
                matches!(
                    replica.ingest(&before, true, Instant::now()),
                    SliceIngest::Applied
                ),
                "the replica takes the first run"
            );
            let outcome = replica.ingest(&after, true, Instant::now());
            assert!(
                matches!(outcome, SliceIngest::Applied),
                "the replica takes the restarted run, got {outcome:?}: the session key is new"
            );
        });
    }

    use crate::daemon::node::SignalHandling;
    use crate::transport::PayloadPath;
    use crate::{embed, lookup, membership, transport};
    use tokio::time;
    /// A member offers only the rung read as ours, whatever its policy: a rung that nobody read, a
    /// silent rung, a refusing rung and a foreign rung stay out of the book until a read admits them.
    #[test]
    fn what_a_member_offers_at_setup_is_the_rungs_read_as_ours() {
        use super::{ProbeAnswer, rungs_offered_at_setup};

        let _guard = ::habilis_network_test_tracing::init();
        let read = [
            (4161, ProbeAnswer::Foreign),
            (5511, ProbeAnswer::Refused),
            (8450, ProbeAnswer::NoAnswer),
            (11743, ProbeAnswer::Ours),
        ];
        assert_eq!(
            rungs_offered_at_setup(&read),
            vec![11743],
            "only the rung read as ours is offered"
        );
        assert!(
            rungs_offered_at_setup(&[]).is_empty(),
            "a ladder that nobody read offers no rung"
        );
    }

    use std::time::Duration;

    use crate::protocol::meshes::{LookupOpts, RelayChoice, Transport, TransportPolicy};

    // A browser has no UDP: it reaches a peer only through the relay, and a
    // data channel's handshake crosses the relay too. `validate` accepts
    // `udp,webrtc` with no relay lookup, because a native node can signal
    // over UDP.
    use crate::daemon::{cohost_arm, node};
    use crate::lookup::test_relay;
    use crate::protocol::Nickname;
    use crate::protocol::meshes::Lookup;
    use crate::util::tuning;
    use tokio::sync::{mpsc, oneshot};
    #[test]
    fn a_browser_refuses_a_mesh_with_no_relay_lookup() {
        let _guard = ::habilis_network_test_tracing::init();
        let dht_only = LookupOpts::new(RelayChoice::Disabled).dht(true);
        let policy =
            TransportPolicy::try_from(&[Transport::Udp, Transport::WebRtc]).expect("valid");
        let transports = lookup::TransportOpts::default().within(&policy);
        let error = super::refuse_in_browser(&dht_only, &policy, transports)
            .expect_err("no path to signal on");
        assert_eq!(
            error.to_string(),
            super::BROWSER_NEEDS_RELAY_LOOKUP,
            "a browser refuses a mesh with no relay lookup with the browser message"
        );

        let relay = LookupOpts::new(RelayChoice::Pinned)
            .mdns(dht_only.mdns)
            .dht(dht_only.dht);
        super::refuse_in_browser(&relay, &policy, transports).expect("the relay signals");
    }

    // A native node without UDP signals its data channel over the relay, as a
    // browser does. `validate` checks the mesh's list, not this node's own
    // narrower paths.
    #[test]
    fn a_node_without_udp_refuses_a_mesh_with_no_relay_lookup() {
        let _guard = ::habilis_network_test_tracing::init();
        let dht_only = LookupOpts::new(RelayChoice::Disabled).dht(true);
        let policy =
            TransportPolicy::try_from(&[Transport::Udp, Transport::WebRtc]).expect("valid");
        let webrtc_only = lookup::TransportOpts::webrtc_only();
        super::member_transports(&dht_only, webrtc_only, &policy)
            .expect_err("no path to signal on");
        let relay = LookupOpts::new(RelayChoice::Pinned)
            .mdns(dht_only.mdns)
            .dht(dht_only.dht);
        super::member_transports(&relay, webrtc_only, &policy).expect("the relay signals");
    }

    // The relay lookup names a relay, but only this node's relay transport
    // can dial it: without one, a browser neither signals nor carries relay
    // payload.
    #[test]
    fn a_browser_refuses_a_node_with_no_relay_transport() {
        let _guard = ::habilis_network_test_tracing::init();
        let lookups = LookupOpts::new(RelayChoice::Pinned);
        let no_relay = |policy: &TransportPolicy| lookup::TransportOpts {
            relay: false,
            ..lookup::TransportOpts::default().within(policy)
        };
        let webrtc =
            TransportPolicy::try_from(&[Transport::Udp, Transport::WebRtc]).expect("valid");
        drop(
            super::refuse_in_browser(&lookups, &webrtc, no_relay(&webrtc))
                .expect_err("no relay to signal on"),
        );
        let relay_payload =
            TransportPolicy::try_from(&[Transport::Udp, Transport::Relay]).expect("valid");
        drop(
            super::refuse_in_browser(&lookups, &relay_payload, no_relay(&relay_payload))
                .expect_err("no relay to carry payload"),
        );
    }

    use crate::testing::{errors_through_runtime_drop, silent_relay_rung};

    // The mesh policy decides multi-hop: the default list has it, a list that
    // leaves it out has none, and no flag says otherwise.
    #[test]
    fn multihop_follows_the_mesh_policy() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for (list, expected) in [
                (vec![], true),
                (vec![Transport::Udp, Transport::WebRtc], false),
                (vec![Transport::Udp, Transport::Multihop], true),
            ] {
                let options = membership::JoinOptions {
                    transport: list.clone(),
                    ..membership::JoinOptions::default()
                };
                let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                let config = super::setup_mesh(
                    kind,
                    super::SetupParams::new(author, embed::SilentSink).max_connections(8),
                )
                .await
                .expect("a loopback mesh sets up");
                assert_eq!(config.transports.multihop.is_some(), expected, "{list:?}");
                config
                    .endpoints
                    .router
                    .shutdown()
                    .await
                    .expect("the router stops");
                if let Some(handle) = config.transports.multihop.as_ref() {
                    handle.close().await;
                }
            }
        });
    }

    /// A child process that lives until the guard drops: a live pid for an owner.
    #[cfg(all(unix, feature = "host"))]
    struct Sleeper(process::Child);

    #[cfg(all(unix, feature = "host"))]
    impl Sleeper {
        fn spawn() -> Self {
            let child = process::Command::new("sleep")
                .arg("120")
                .spawn()
                .expect("a sleep process");
            // The start times of two processes differ by a tick at least.
            thread::sleep(Duration::from_millis(50));
            Self(child)
        }
    }

    #[cfg(all(unix, feature = "host"))]
    impl Drop for Sleeper {
        fn drop(&mut self) {
            drop(self.0.kill());
            drop(self.0.wait());
        }
    }

    /// The key lock of an earlier run of `state`, held by this process.
    #[cfg(all(unix, feature = "host"))]
    fn earlier_run_of(state: &Path) -> fs::File {
        let taken = super::take_key_lock(&super::key_lock_path(state)).expect("the lock file");
        let super::LockTry::Taken(lock) = taken else {
            panic!("the lock of a new folder is free");
        };
        lock
    }

    /// An agent that restarts at once meets the key lock of its old run while that run ends: the start waits
    /// for it, and it is not refused.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_waits_for_an_earlier_run_that_ends() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-served");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            super::say_holder_ends(&earlier).expect("the line of the holder");
            let ending = tokio::spawn(async move {
                time::sleep(Duration::from_millis(700)).await;
                drop(earlier);
            });
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let params = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .state_file(state);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("the start waits for the earlier run");
            ending.await.expect("the earlier run ends");
            config
                .endpoints
                .router
                .shutdown()
                .await
                .expect("the router stops");
            if let Some(handle) = config.transports.multihop.as_ref() {
                handle.close().await;
            }
        });
    }

    /// Names `owner`, a live process, in the key lock of an earlier run.
    #[cfg(all(unix, feature = "host"))]
    fn name_owner(earlier: &fs::File, owner: &Sleeper) {
        let owner = super::Owner::try_new(owner.0.id()).expect("a live owner");
        super::say_holder_owner(earlier, owner).expect("the line of the holder");
    }

    /// A second start beside a daemon that stays is a twin: it gets its refusal at once, with no wait.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_beside_a_run_with_a_live_owner_does_not_wait() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-wait-live-owner");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            let owner = Sleeper::spawn();
            name_owner(&earlier, &owner);
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let params = super::SetupParams::new(author, embed::SilentSink).state_file(state);
            time::pause();
            let began = time::Instant::now();
            let stayed = super::wait_for_earlier_run(&kind, &params)
                .await
                .expect("the wait refuses nothing");
            assert_eq!(stayed, None, "the start waited for a run that stays");
            assert_eq!(began.elapsed(), Duration::ZERO, "the start slept");
        });
    }

    /// A daemon whose owner is gone ends, so a start waits for it.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_waits_for_a_run_whose_owner_is_gone() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-gone-owner");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            let owner = Sleeper::spawn();
            name_owner(&earlier, &owner);
            // the drop ends the owner and reaps it
            drop(owner);
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let params = super::SetupParams::new(author, embed::SilentSink).state_file(state);
            time::pause();
            let stayed = super::wait_for_earlier_run(&kind, &params)
                .await
                .expect("the wait refuses nothing");
            assert_eq!(
                stayed,
                Some(tuning::earlier_run_wait()),
                "the start did not wait for a run that ends"
            );
        });
    }

    /// A mesh that a start can join, and its id.
    #[cfg(all(unix, feature = "host"))]
    fn loopback_mesh() -> (Mesh, MeshId) {
        use crate::protocol::{MeshConfig, MeshName, Seed};
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([7u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        (mesh, id)
    }

    /// What a new start on `state` waits for on a paused clock, and how long it slept.
    #[cfg(all(unix, feature = "host"))]
    async fn wait_of_a_start_on(state: PathBuf) -> (Option<Duration>, Duration) {
        let options = membership::JoinOptions::default();
        let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
        let params = super::SetupParams::new(author, embed::SilentSink).state_file(state);
        time::pause();
        let began = time::Instant::now();
        let waited = super::wait_for_earlier_run(&kind, &params)
            .await
            .expect("the wait refuses nothing");
        (waited, began.elapsed())
    }

    /// A signal ends a daemon and not its owner, so the word of the run counts beside an owner that runs.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_waits_for_a_run_that_says_it_ends_beside_a_live_owner() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-ends-live");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            let owner = Sleeper::spawn();
            name_owner(&earlier, &owner);
            super::say_holder_ends(&earlier).expect("the line of the holder");
            let (waited, _) = wait_of_a_start_on(state).await;
            assert_eq!(
                waited,
                Some(tuning::earlier_run_wait()),
                "the run says that it ends, so its key lock is free soon"
            );
        });
    }

    /// The end of an agent: its daemon sees the owner go and says that it ends.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_waits_for_a_run_that_says_it_ends_and_whose_owner_is_gone() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-ends-gone");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            let owner = Sleeper::spawn();
            name_owner(&earlier, &owner);
            drop(owner);
            super::say_holder_ends(&earlier).expect("the line of the holder");
            let (waited, _) = wait_of_a_start_on(state).await;
            assert_eq!(
                waited,
                Some(tuning::earlier_run_wait()),
                "the run says that it ends, and its owner is gone too"
            );
        });
    }

    /// A run that says nothing and names no owner stays: it can be a run with no owner, or one of an older release.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_beside_a_run_that_says_nothing_does_not_wait() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-wait-silent");
            let state = dir.path().join("session.json");
            let _earlier = earlier_run_of(&state);
            let (waited, slept) = wait_of_a_start_on(state).await;
            assert_eq!(waited, None, "the start waited for a run that stays");
            assert_eq!(slept, Duration::ZERO, "the start slept");
        });
    }

    /// The line grows by words, so a later word keeps an earlier one. An older release reads the first 2 words only.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_line_of_a_holder_keeps_its_owner_when_it_says_that_it_ends() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-wait-line");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            let owner = Sleeper::spawn();
            name_owner(&earlier, &owner);
            super::say_holder_ends(&earlier).expect("the line of the holder");

            let line = super::key_line(&earlier).expect("the line of this process");
            assert!(line.ends, "the line does not say that the run ends");
            assert_eq!(
                line.owner.map(super::Owner::pid),
                Some(owner.0.id()),
                "the line lost the owner"
            );
            let text = fs::read_to_string(super::key_lock_path(&state)).expect("the lock file");
            let first: Vec<&str> = text.split_whitespace().take(2).collect();
            assert_eq!(
                first,
                [process::id().to_string(), line.start.to_string()],
                "an older release does not find the holder: {text:?}"
            );
        });
    }

    /// An older release reads the first 2 words of the line only, also of the line with each word.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_line_of_a_replaced_holder_keeps_each_word() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-wait-replaced-line");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            let owner = Sleeper::spawn();
            name_owner(&earlier, &owner);
            super::say_holder_replaced(&earlier).expect("the line of the holder");
            super::say_holder_ends(&earlier).expect("the line of the holder");

            let line = super::key_line(&earlier).expect("the line of this process");
            assert!(
                line.replaced && line.ends,
                "a later word dropped an earlier one"
            );
            assert_eq!(
                line.owner.map(super::Owner::pid),
                Some(owner.0.id()),
                "the line lost the owner"
            );
            let text = fs::read_to_string(super::key_lock_path(&state)).expect("the lock file");
            let first: Vec<&str> = text.split_whitespace().take(2).collect();
            assert_eq!(
                first,
                [process::id().to_string(), line.start.to_string()],
                "an older release does not find the holder: {text:?}"
            );
        });
    }

    /// A member in this process with a runtime base and no state file holds the daemon lock, and its record names a
    /// state file that no run writes. A twin of it is refused at once.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_beside_a_run_that_writes_no_state_file_does_not_wait() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-wait-no-file");
            let base = dir.path();
            let (mesh, mesh_id) = loopback_mesh();
            let author = Nickname::try_new("twin").expect("a nickname");
            let _earlier = super::hold_daemon_lock_now(Some(base), &mesh_id, &author, None)
                .expect("the daemon lock of the first member")
                .expect("a runtime base has a daemon lock");
            let params =
                super::SetupParams::new(author, embed::SilentSink).runtime_base(base.to_path_buf());
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };
            time::pause();
            let began = time::Instant::now();
            let waited = super::wait_for_earlier_run(&kind, &params)
                .await
                .expect("the wait refuses nothing");
            let slept = began.elapsed();
            assert_eq!(waited, None, "the start waited for a run that stays");
            assert_eq!(slept, Duration::ZERO, "the start slept");
        });
    }

    /// A start with another state file meets the daemon lock of the run. The record names the state file of that run,
    /// and the run says in its key lock that it ends, also after it gave that lock back.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_waits_for_the_daemon_lock_of_a_run_that_says_it_ends() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-record");
            let base = dir.path();
            let state = base.join("old.json");
            let (mesh, mesh_id) = loopback_mesh();
            let author = Nickname::try_new("twin").expect("a nickname");
            let _daemon = super::hold_daemon_lock_now(Some(base), &mesh_id, &author, Some(&state))
                .expect("the daemon lock of the first run")
                .expect("a runtime base has a daemon lock");
            let key_lock = earlier_run_of(&state);
            super::say_holder_ends(&key_lock).expect("the line of the holder");
            key_lock.unlock().expect("the run gives the key lock back");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .runtime_base(base.to_path_buf())
                .state_file(base.join("new.json"));
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };
            time::pause();
            let waited = super::wait_for_earlier_run(&kind, &params)
                .await
                .expect("the wait refuses nothing");
            assert_eq!(
                waited,
                Some(tuning::earlier_run_wait()),
                "the run that ends still holds the daemon lock of the member"
            );
        });
    }

    /// A run that says that it ends and does not end holds a start for the bound only: the step that meets it
    /// refuses it then.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_wait_for_an_earlier_run_ends_at_its_bound() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-bound");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            super::say_holder_ends(&earlier).expect("the line of the holder");
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let params = super::SetupParams::new(author, embed::SilentSink).state_file(state);
            time::pause();
            let began = time::Instant::now();
            let stayed = super::wait_for_earlier_run(&kind, &params)
                .await
                .expect("the wait refuses nothing");
            let (waited, bound) = (began.elapsed(), tuning::earlier_run_wait());
            assert_eq!(stayed, Some(bound), "the run is still there at the bound");
            assert!(waited >= bound, "waited {waited:?}, the bound is {bound:?}");
            assert!(
                waited < bound + Duration::from_secs(1),
                "waited {waited:?}, the bound is {bound:?}"
            );
        });
    }

    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_waited_for_a_run_that_stays_is_refused_and_says_so() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", super::EARLIER_RUN_WAIT);
        ::habilis_network_test_tracing::run(guard, async {
            let dir = TempDir::new("habilis-wait-refused");
            let state = dir.path().join("session.json");
            let earlier = earlier_run_of(&state);
            super::say_holder_ends(&earlier).expect("the line of the holder");
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let params = super::SetupParams::new(author, embed::SilentSink).state_file(state);
            time::pause();
            let Err(refused) = super::setup_mesh(kind, params).await else {
                panic!("the run that stays holds the member key");
            };
            let bound = tuning::earlier_run_wait();
            assert!(
                matches!(&refused, super::SetupError::KeyHeld { waited: Some(waited), .. } if *waited == bound),
                "{refused:?}"
            );
            let text = refused.to_string();
            assert!(
                text.starts_with("an earlier daemon did not end in 15 s: "),
                "{text}"
            );
        });
    }

    /// The member of a state file does not depend on the process that owns the daemon: an agent that restarts
    /// is a new owner, and its peers must see the same member, 1 run later.
    #[cfg(all(unix, feature = "host"))]
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_new_owner_of_a_state_file_is_the_same_member_and_a_later_run() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-owner-wiring");
            let state = dir.path().join("session.json");
            let (first_owner, second_owner) = (Sleeper::spawn(), Sleeper::spawn());
            let start = |owner: u32| {
                let state = state.clone();
                async move {
                    let options = membership::JoinOptions::default();
                    let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                    let params = super::SetupParams::new(author, embed::SilentSink)
                        .max_connections(8)
                        .state_file(state);
                    let config = super::setup_mesh(kind, params)
                        .await
                        .expect("a loopback mesh sets up");
                    let config = config.set_owner_pid(owner).expect("a live owner");
                    let keys = ended(config.mesh.keys.clone());
                    config
                        .endpoints
                        .router
                        .shutdown()
                        .await
                        .expect("the router stops");
                    if let Some(handle) = config.transports.multihop.as_ref() {
                        handle.close().await;
                    }
                    keys
                }
            };

            let first = start(first_owner.0.id()).await;
            let stored = store_a_run_ahead(&state, first.run);
            let next = start(second_owner.0.id()).await;

            assert_eq!(
                member_key(&first),
                member_key(&next),
                "a new owner of the state file is another member"
            );
            assert_eq!(next.run, stored + 1, "and the run goes on");
        });
    }

    /// A clean leave keeps the member key and the run counter of a state file that the caller named, so
    /// the same node that joins the same mesh again on that path is the same member, one run later. The
    /// state file goes.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_clean_leave_keeps_the_member_of_an_explicit_state_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-leave-keeps-member");
            let state = dir.path().join("session.json");
            let stay = |mesh: Option<String>| {
                let state = state.clone();
                async move {
                    let options = membership::JoinOptions::default().mesh(mesh);
                    let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                    let params = super::SetupParams::new(author, embed::SilentSink)
                        .max_connections(8)
                        .state_file(state.clone());
                    let config = super::setup_mesh(kind, params)
                        .await
                        .expect("a loopback mesh sets up");
                    let shown = (config.member_key(), config.mesh.keys.run);
                    let joined = config.mesh_id().to_string();
                    let (inbound_tx, _inbound_rx) = mpsc::channel(1);
                    let node = node::Node::spawn(
                        config,
                        membership::MembershipApp::new(inbound_tx),
                        None,
                        SignalHandling::Leave,
                    );
                    let deadline = time::Instant::now() + Duration::from_secs(10);
                    while !state.exists() && time::Instant::now() < deadline {
                        time::sleep(Duration::from_millis(20)).await;
                    }
                    assert!(state.exists(), "the run writes its state file");
                    node.leave().await.expect("the node leaves");
                    (shown, joined)
                }
            };

            let ((first_key, first_run), mesh) = stay(None).await;
            let left_state_file = state.exists();
            let key_stays = state.with_extension("key").exists();
            let run_stays = state.with_extension("run").exists();
            let stored = store_a_run_ahead(&state, first_run);
            let ((second_key, second_run), _) = stay(Some(mesh)).await;

            assert!(!left_state_file, "the state file goes at a clean leave");
            assert!(key_stays, "a clean leave keeps the member key");
            assert!(run_stays, "and the run counter");
            assert!(first_key.is_some(), "a member key is shown");
            assert_eq!(first_key, second_key, "the same node is the same member");
            assert_eq!(second_run, stored + 1, "a later run, as a restart goes on");
        });
    }

    /// The member key is one value in 3 places: what the config names before the loop, what the node
    /// shows as its own in its snapshot, and what another node shows for it in its roster. The loop signs
    /// its proofs with the key of the mesh and the config derives the same key from the seed again, so a
    /// second derive, or none, would show here as 3 different keys.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn the_member_key_is_the_same_before_the_loop_in_our_snapshot_and_in_another_roster() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
                let options = |nick: &str, mesh: Option<String>| -> membership::JoinOptions {
                    let base = membership::JoinOptions::default()
                        .lookup(vec![Lookup::Relay])
                        .relay_urls(vec![relay.to_string()]);
                    base.mesh(mesh).nick(Some(nick.to_owned()))
                };
                let first_options = options("member-a", None);
                let nickname = Nickname::try_new("member-a").ok();
                let (kind, author) =
                    membership::resolve_kind(&first_options, nickname).expect("a kind");
                let params = super::SetupParams::new(author, embed::SilentSink).max_connections(8);
                let config = super::setup_mesh(kind, params)
                    .await
                    .expect("a relay mesh sets up");
                let before: Option<String> = config.member_key().map(|key| key.to_string());
                let mesh = config.mesh_id().to_string();
                let (inbound_tx, _inbound_rx) = mpsc::channel(1);
                let first = node::Node::spawn(
                    config,
                    membership::MembershipApp::new(inbound_tx),
                    None,
                    SignalHandling::Leave,
                );
                let second_options = options("member-b", Some(mesh));
                let (sink, _events) = membership::json_sink();
                let second = membership::join(&second_options, sink)
                    .await
                    .expect("the second member joins");

                let deadline = time::Instant::now() + Duration::from_secs(60);
                let mut seen_by_second: Option<String> = None;
                while seen_by_second.is_none() && time::Instant::now() < deadline {
                    let json = second
                        .request(|reply| {
                            membership::Request::Inspect(membership::Inspect::Peers { reply })
                        })
                        .await
                        .unwrap_or_default();
                    let roster: serde_json::Value =
                        serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
                    let rows = roster["peers"].as_array().cloned().unwrap_or_default();
                    let row = rows.iter().find(|row| row["nickname"] == "member-a");
                    seen_by_second = row
                        .and_then(|row| row["member"].as_str())
                        .map(str::to_owned);
                    time::sleep(Duration::from_millis(250)).await;
                }
                let (reply, answer) = oneshot::channel();
                first
                    .sender()
                    .send(membership::Request::Inspect(membership::Inspect::Peers {
                        reply,
                    }))
                    .await
                    .expect("the loop of the first node runs");
                let own_json = answer.await.expect("the first node answers");
                let own: serde_json::Value =
                    serde_json::from_str(&own_json).unwrap_or(serde_json::Value::Null);
                let own_member: Option<String> = own["own_member"].as_str().map(str::to_owned);
                first.leave().await.expect("the first node leaves");
                second.node.leave().await.expect("the second node leaves");

                assert!(before.is_some(), "the config names a member key");
                assert_eq!(
                    before, own_member,
                    "the key before the loop is the own member of the snapshot"
                );
                assert_eq!(
                    before, seen_by_second,
                    "another node shows the same key for the member"
                );
            },
        );
    }

    /// One state path keeps one seed, and the node shows another member key on each mesh: two meshes
    /// on one state path are not linked by the key.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn one_state_path_shows_another_member_key_on_another_mesh() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = TempDir::new("habilis-member-per-mesh");
            let state = dir.path().join("session.json");
            let start = || {
                let state = state.clone();
                async move {
                    let options = membership::JoinOptions::default();
                    let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                    let params = super::SetupParams::new(author, embed::SilentSink)
                        .max_connections(8)
                        .state_file(state);
                    let config = super::setup_mesh(kind, params)
                        .await
                        .expect("a loopback mesh sets up");
                    let shown = config.member_key();
                    let mesh = config.mesh_id().clone();
                    config
                        .endpoints
                        .router
                        .shutdown()
                        .await
                        .expect("the router stops");
                    if let Some(handle) = config.transports.multihop.as_ref() {
                        handle.close().await;
                    }
                    drop(ended(config.mesh.keys.clone()));
                    (shown, mesh)
                }
            };

            let (first, first_mesh) = start().await;
            let (second, second_mesh) = start().await;

            assert_ne!(
                first_mesh, second_mesh,
                "the premise: 2 creates are 2 meshes"
            );
            assert!(first.is_some(), "a member key is shown");
            assert_ne!(
                first, second,
                "one state path, one seed, and the same member key on 2 meshes"
            );
        });
    }

    // A node without UDP takes part in multihop when the policy has it: the rule is that
    // a direct path exists, `udp` or `webrtc`, and not `udp` alone. With neither, the
    // underlay has no direct path to forward over, and there is no handle. A node may run with
    // fewer transports than the policy names, which is how a list with `webrtc` and `multihop`
    // meets a node that has no `udp`.
    #[test]
    fn a_member_without_udp_gets_a_multihop_handle_when_it_has_webrtc() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay_url, _relay) = test_relay::spawn_plain().await.expect("a local relay");
            for (transports, expected) in [
                (
                    lookup::TransportOpts {
                        udp: false,
                        ..lookup::TransportOpts::default()
                    },
                    true,
                ),
                (
                    lookup::TransportOpts {
                        udp: false,
                        webrtc: false,
                        ..lookup::TransportOpts::default()
                    },
                    false,
                ),
            ] {
                // A node without UDP needs the relay: it carries the offers of its data channels.
                let options = membership::JoinOptions {
                    transport: vec![Transport::WebRtc, Transport::Multihop],
                    lookup: vec![Lookup::Relay],
                    relay_urls: vec![relay_url.to_string()],
                    ..membership::JoinOptions::default()
                };
                let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                let config = super::setup_mesh(
                    kind,
                    super::SetupParams::new(author, embed::SilentSink)
                        .max_connections(8)
                        .transports(transports),
                )
                .await
                .expect("a mesh sets up");
                assert_eq!(
                    config.transports.multihop.is_some(),
                    expected,
                    "{transports:?}"
                );
                if let Some(handle) = config.transports.multihop.as_ref() {
                    assert_eq!(
                        handle.link_cost(),
                        habilis_network_iroh_multihop_transport::NATIVE_LINK_FLOOR,
                        "{transports:?}"
                    );
                }
                // Leave closes what setup bound, the endpoint, the underlay and the leg.
                leave_and_keep_handles(config).await;
            }
        });
    }

    // A node run without `udp` has no IP on any of its endpoints. Its underlay rides WebRTC and
    // the relay: it has no IP socket, and it has the WebRTC leg that carries its cells.
    #[test]
    fn the_underlay_of_a_member_without_udp_has_no_ip_socket_and_has_a_webrtc_leg() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay_url, _relay) = test_relay::spawn_plain().await.expect("a local relay");
            let options = membership::JoinOptions {
                transport: vec![Transport::WebRtc, Transport::Multihop],
                lookup: vec![Lookup::Relay],
                relay_urls: vec![relay_url.to_string()],
                ..membership::JoinOptions::default()
            };
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let config = super::setup_mesh(
                kind,
                super::SetupParams::new(author, embed::SilentSink)
                    .max_connections(8)
                    .transports(lookup::TransportOpts {
                        udp: false,
                        ..lookup::TransportOpts::default()
                    }),
            )
            .await
            .expect("a mesh sets up");
            let leg = config
                .transports
                .underlay_webrtc
                .as_ref()
                .expect("the underlay has a WebRTC leg");
            assert!(
                leg.endpoint.bound_sockets().is_empty(),
                "the underlay has no IP socket: {:?}",
                leg.endpoint.bound_sockets()
            );
            // Leave closes what setup bound, the endpoint, the underlay and the leg.
            leave_and_keep_handles(config).await;
        });
    }

    // `max_connections` comes from the caller and is the cap as it is, with no clamp. Every option
    // set (`Opts`, the C struct, the browser object) ends in `setup_mesh`, so this is the one place
    // that has to hold.
    #[test]
    fn the_cap_follows_the_params() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for (max_connections, want) in [(8, 8), (16, 16)] {
                let options = membership::JoinOptions::default();
                let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                let config = super::setup_mesh(
                    kind,
                    super::SetupParams::new(author, embed::SilentSink)
                        .max_connections(max_connections),
                )
                .await
                .expect("a loopback mesh sets up");
                assert_eq!(
                    config.runtime.max_connections, want,
                    "the gossip view for {max_connections}"
                );
                assert_eq!(
                    config.transports.webrtc_admission.cap(),
                    want,
                    "the ceiling for {max_connections}"
                );
                config
                    .endpoints
                    .router
                    .shutdown()
                    .await
                    .expect("the router stops");
                if let Some(handle) = config.transports.multihop.as_ref() {
                    handle.close().await;
                }
            }
        });
    }

    // The cap has a minimum of 8, and every number below it, `0` too, is an error that names the
    // minimum and the value. No value is raised to the minimum.
    #[test]
    fn a_cap_under_the_minimum_is_a_setup_error_that_names_the_minimum_and_the_value() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for max_connections in 0..8_usize {
                let options = membership::JoinOptions::default();
                let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
                let error = super::setup_mesh(
                    kind,
                    super::SetupParams::new(author, embed::SilentSink)
                        .max_connections(max_connections),
                )
                .await
                .expect_err("a cap under 8 is refused at setup");
                assert!(
                    matches!(
                        error,
                        super::SetupError::MaxConnectionsBelowMinimum { value, minimum }
                            if value == max_connections && minimum == tuning::MIN_MAX_CONNECTIONS
                    ),
                    "the error holds the value {max_connections} and the minimum: {error:?}"
                );
            }
        });
    }

    // The second entry: an injected endpoint makes its own admission table from the cap, so it
    // refuses a cap under the minimum with the same error as `setup_mesh`, before it binds.
    #[test]
    fn an_injected_endpoint_with_a_cap_under_the_minimum_is_refused_at_bind() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let secret = iroh::SecretKey::from_bytes(&[93; 32]);
            for max_connections in [0, 7] {
                let error = super::InjectedEndpoint::bind(
                    &LookupOpts::loopback(),
                    secret.clone(),
                    Vec::new(),
                    lookup::TransportHandles {
                        webrtc: Some(lookup::build_webrtc_handle(secret.public())),
                        ..lookup::TransportHandles::default()
                    },
                    max_connections,
                )
                .await
                .expect_err("a cap under 8 is refused at bind");
                assert!(
                    matches!(
                        error,
                        super::SetupError::MaxConnectionsBelowMinimum { value, minimum }
                            if value == max_connections && minimum == tuning::MIN_MAX_CONNECTIONS
                    ),
                    "the error holds the value {max_connections} and the minimum: {error:?}"
                );
            }
        });
    }

    #[test]
    fn the_text_of_a_cap_under_the_minimum_is_pinned() {
        let error = super::SetupError::MaxConnectionsBelowMinimum {
            value: 7,
            minimum: tuning::MIN_MAX_CONNECTIONS,
        };
        assert_eq!(
            error.to_string(),
            "max connections is 7: the lowest value is 8 (the default is 16)",
            "the text names the value, the minimum and the default"
        );
    }

    // The default of the one bound: 16 direct connections, gossip neighbors, `WebRTC` sessions
    // and unicast connections together.
    #[test]
    fn the_default_bound_is_16_connections() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            tuning::MAX_CONNECTIONS,
            16,
            "the default of max_connections is 16"
        );
    }

    /// A multihop handle on `secret`, with its underlay on the key that the handle derives.
    async fn multihop_on(
        secret: &iroh::SecretKey,
        relay_payload: PayloadPath,
    ) -> habilis_network_iroh_multihop_transport::MultihopHandle {
        use habilis_network_iroh_multihop_transport::{MultihopHandle, underlay_secret};
        use iroh::endpoint::presets;

        let underlay: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(secret))
            .relay_mode(iroh::RelayMode::Disabled)
            .bind()
            .await
            .expect("bind an underlay");
        MultihopHandle::new(
            secret,
            underlay,
            lookup::multihop_handle_config(relay_payload),
        )
        .expect("underlay on the derived key")
    }

    /// An endpoint a caller built to inject: the engine's wiring, a multihop
    /// handle with `relay_payload`, and one key.
    async fn injected(relay_payload: PayloadPath) -> super::InjectedEndpoint {
        let secret = iroh::SecretKey::from_bytes(&[91; 32]);
        let webrtc = lookup::build_webrtc_handle(secret.public());
        let handle = multihop_on(&secret, relay_payload).await;
        super::InjectedEndpoint::bind(
            &LookupOpts::loopback(),
            secret,
            Vec::new(),
            lookup::TransportHandles {
                multihop: Some(handle),
                webrtc: Some(webrtc),
                admission: None,
                role: lookup::EndpointRole::Peer,
                home: lookup::HomePolicy::default(),
                options: lookup::TransportOpts::default(),
                mesh_relays: None,
                lan_service: lookup::LanService::default(),
            },
            tuning::MAX_CONNECTIONS,
        )
        .await
        .expect("the injected endpoint binds")
    }

    /// A handle made from a key other than the one the endpoint binds is refused
    /// by `bind`, both for the `WebRTC` transport and for the multihop handle.
    #[test]
    fn an_injected_handle_on_another_key_is_refused_at_bind() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let secret = iroh::SecretKey::from_bytes(&[91; 32]);
            let other = iroh::SecretKey::from_bytes(&[5; 32]);
            let lookups = LookupOpts::loopback();
            let bind = |webrtc, multihop| {
                super::InjectedEndpoint::bind(
                    &lookups,
                    secret.clone(),
                    Vec::new(),
                    lookup::TransportHandles {
                        multihop,
                        webrtc,
                        admission: None,
                        role: lookup::EndpointRole::Peer,
                        home: lookup::HomePolicy::default(),
                        options: lookup::TransportOpts::default(),
                        mesh_relays: None,
                        lan_service: lookup::LanService::default(),
                    },
                    tuning::MAX_CONNECTIONS,
                )
            };
            let own_webrtc = lookup::build_webrtc_handle(secret.public());
            let other_webrtc = lookup::build_webrtc_handle(other.public());

            let other_hop = multihop_on(&other, PayloadPath::DirectOnly).await;
            let hop_error = bind(Some(own_webrtc.clone()), Some(other_hop.clone()))
                .await
                .expect_err("a hop identity on another key");
            assert!(hop_error.to_string().contains("multihop"), "{hop_error}");
            other_hop.close().await;

            let webrtc_error = bind(Some(other_webrtc), None)
                .await
                .expect_err("a WebRTC handle on another key");
            assert!(
                webrtc_error.to_string().contains("WebRTC"),
                "{webrtc_error}"
            );

            // A refused handle is not bound, so the one that was refused is still free.
            let accepted = bind(Some(own_webrtc.clone()), None)
                .await
                .expect("handles on the bound key are accepted");
            accepted.endpoint.close().await;

            let table = transport::SignalAdmission::new(tuning::MAX_CONNECTIONS);
            let table_error = super::InjectedEndpoint::bind(
                &lookups,
                secret.clone(),
                Vec::new(),
                lookup::TransportHandles {
                    webrtc: Some(own_webrtc),
                    admission: Some(table),
                    ..lookup::TransportHandles::default()
                },
                tuning::MAX_CONNECTIONS,
            )
            .await
            .expect_err("a caller's admission table");
            assert!(
                table_error.to_string().contains("admission"),
                "{table_error}"
            );
        });
    }

    /// The hook of an injected endpoint reports its connections to the table the mesh
    /// enforces: a peer that dials it holds a direct slot there, and the count rises.
    #[test]
    fn an_injected_endpoints_hook_reports_to_its_admission_table() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // Only the unicast ALPN counts against the ceiling; every connection still lands in the slot table.
            const ALPN: &[u8] = transport::UNICAST_ALPN;
            let secret = iroh::SecretKey::from_bytes(&[92; 32]);
            let injected: super::InjectedEndpoint = super::InjectedEndpoint::bind(
                &LookupOpts::loopback(),
                secret.clone(),
                vec![ALPN.to_vec()],
                lookup::TransportHandles {
                    webrtc: Some(lookup::build_webrtc_handle(secret.public())),
                    ..lookup::TransportHandles::default()
                },
                tuning::MAX_CONNECTIONS,
            )
            .await
            .expect("the injected endpoint binds");
            assert_eq!(injected.admission.direct_units(), 0, "no peer dialed yet");

            let dialer = lookup::build_peer_endpoint(&LookupOpts::loopback())
                .await
                .expect("a dialer binds");
            let server = injected.endpoint.clone();
            let serving = tokio::spawn(async move {
                let incoming = server.accept().await.expect("an incoming connection");
                incoming.await.expect("the handshake completes")
            });
            let connection = dialer
                .connect(injected.endpoint.addr(), ALPN)
                .await
                .expect("the dial connects");
            let _served = serving.await.expect("the accept task");

            // The hook runs after the handshake, so the slot may land a moment after the dial.
            let mut units = 0;
            for _ in 0..200 {
                units = injected.admission.direct_units();
                if units > 0 {
                    break;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                units, 1,
                "the endpoint's hook did not report the dialer to its table"
            );

            drop(connection);
            dialer.close().await;
            injected.endpoint.close().await;
        });
    }

    async fn setup_with(
        list: Vec<Transport>,
        injected: super::InjectedEndpoint,
    ) -> anyhow::Result<super::EventLoopConfig> {
        let options = membership::JoinOptions {
            transport: list,
            ..membership::JoinOptions::default()
        };
        let (kind, author) = membership::resolve_kind(&options, None)?;
        super::setup_mesh(
            kind,
            super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .endpoint(injected),
        )
        .await
        .map_err(anyhow::Error::from)
    }

    // An injected endpoint obeys the mesh policy too: a handle on a mesh whose
    // list has no `multihop` is dropped, so it advertises no link-state and takes
    // none in.
    #[test]
    fn an_injected_multihop_handle_is_dropped_when_the_mesh_has_no_multihop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let first = injected(PayloadPath::DirectOnly).await;
            let (first_endpoint, first_handle) = (first.endpoint.clone(), first.multihop.clone());
            let config = setup_with(vec![Transport::Udp, Transport::WebRtc], first)
                .await
                .expect("a loopback mesh sets up");
            assert!(
                config.transports.multihop.is_none(),
                "no multihop on a udp,webrtc mesh"
            );
            config
                .endpoints
                .router
                .shutdown()
                .await
                .expect("the router stops");
            if let Some(handle) = first_handle {
                handle.close().await;
            }
            first_endpoint.close().await;

            let default_list = setup_with(Vec::new(), injected(PayloadPath::DirectOnly).await)
                .await
                .expect("a loopback mesh sets up");
            assert!(
                default_list.transports.multihop.is_some(),
                "the default list has it"
            );
            default_list
                .endpoints
                .router
                .shutdown()
                .await
                .expect("the router stops");
            if let Some(handle) = default_list.transports.multihop.as_ref() {
                handle.close().await;
            }
        });
    }

    /// Relays that nothing listens on: enough for a mesh to have its relay on. With 2, an
    /// endpoint chooses its home, so it needs no relay address at the setup.
    const DEAD_RELAYS: [&str; 2] = ["http://127.0.0.1:1/", "http://127.0.0.1:2/"];

    /// An endpoint bound with or without UDP on the lookups of `options`.
    async fn injected_on(
        options: &membership::JoinOptions,
        udp: bool,
    ) -> anyhow::Result<super::EventLoopConfig> {
        let (kind, author) = membership::resolve_kind(options, None)?;
        let lookups = super::validated_mesh_config(&kind)?.lookups.clone();
        let secret = iroh::SecretKey::from_bytes(&[93; 32]);
        let injected: super::InjectedEndpoint = super::InjectedEndpoint::bind(
            &lookups,
            secret.clone(),
            Vec::new(),
            lookup::TransportHandles {
                webrtc: Some(lookup::build_webrtc_handle(secret.public())),
                options: lookup::TransportOpts::default().udp(udp),
                ..lookup::TransportHandles::default()
            },
            tuning::MAX_CONNECTIONS,
        )
        .await?;
        let endpoint = injected.endpoint.clone();
        let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
            .max_connections(8)
            .endpoint(injected);
        let setup = super::setup_mesh(kind, params).await;
        if setup.is_err() {
            endpoint.close().await;
        }
        Ok(setup?)
    }

    // The loop acts on the sockets that the endpoint has, not on what the options of the
    // mesh would have given it.
    #[test]
    fn an_injected_endpoint_without_udp_gives_a_loop_without_udp() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let options: membership::JoinOptions = membership::JoinOptions::default()
                .lookup(vec![Lookup::Relay])
                .relay_urls(DEAD_RELAYS.map(str::to_owned).to_vec());
            for (udp, expected) in [
                (false, super::UdpTransport::Absent),
                (true, super::UdpTransport::Present),
            ] {
                let mut config = injected_on(&options, udp)
                    .await
                    .expect("a mesh with a relay sets up");

                assert_eq!(
                    config.transports.local_udp_transport, expected,
                    "bound with udp: {udp}"
                );
                // A mesh with a relay also has the probes of its rungs to close.
                if let Some(probe) = config.rendezvous.rung_probe.take() {
                    probe.stop_and_wait().await;
                }
                let closes = mem::take(&mut config.rendezvous.prober_closes);
                cohost_arm::wait_for_prober_closes(closes).await;
                config
                    .endpoints
                    .router
                    .shutdown()
                    .await
                    .expect("the router stops");
                config.endpoints.endpoint.close().await;
            }
        });
    }

    // With no UDP and no relay the node could link to nobody.
    #[test]
    fn an_injected_endpoint_without_udp_is_refused_on_a_mesh_with_no_relay() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let refused: anyhow::Error = injected_on(&membership::JoinOptions::default(), false)
                .await
                .map(drop)
                .expect_err("a node that reaches nobody");

            assert!(format!("{refused:#}").contains("relay"), "{refused:#}");
        });
    }

    // Whether the relay may carry cells is a rule of the mesh: a handle that lets
    // it, on a lookup-only mesh, is refused.
    #[test]
    fn an_injected_multihop_handle_that_lets_the_relay_carry_cells_is_refused() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let refused = injected(PayloadPath::RelayAllowed).await;
            let (endpoint, handle) = (refused.endpoint.clone(), refused.multihop.clone());
            let error = setup_with(Vec::new(), refused)
                .await
                .expect_err("relay cells on a lookup-only mesh");
            assert!(format!("{error:#}").contains("relay"), "{error:#}");
            if let Some(handle) = handle {
                handle.close().await;
            }
            endpoint.close().await;
        });
    }

    /// Regression for `Endpoint dropped without calling Endpoint::close` on a
    /// Ctrl-C in the first seconds of a run. The startup probe was detached,
    /// so `Node::leave` had nothing to wait for: `main` returned while the
    /// probe was still waiting for its relay, or still closing, and the runtime
    /// drop took its endpoint down open.
    #[test]
    fn a_departure_during_the_startup_rung_probe_closes_its_endpoint() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_silent, rung) = silent_relay_rung();

        let errors = errors_through_runtime_drop(async {
            let probe =
                super::spawn_startup_rung_confirmation(vec![rung], mpsc::unbounded_channel().0)
                    .expect("a ladder to walk");
            // Let the probe bind and start waiting for its relay.
            time::sleep(Duration::from_millis(200)).await;
            probe.stop_and_wait().await;
        });

        assert!(
            !errors.contains("Endpoint dropped without calling"),
            "the startup rung probe's endpoint reached its drop open:\n{errors}"
        );
    }

    /// Spawn a node on `config`, give back the endpoint and the underlay handle it was
    /// set up with, and leave. The clones keep the answer readable after the node is gone.
    async fn leave_and_keep_handles(
        config: super::EventLoopConfig,
    ) -> (
        iroh::Endpoint,
        Option<habilis_network_iroh_multihop_transport::MultihopHandle>,
    ) {
        let endpoint = config.endpoints.endpoint.clone();
        let underlay = config.transports.multihop.clone();
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let node = node::Node::spawn(
            config,
            membership::MembershipApp::new(inbound_tx),
            None,
            SignalHandling::Leave,
        );
        node.leave().await.expect("the node leaves");
        (endpoint, underlay)
    }

    // The node closes what its setup bound, so iroh has nothing to log as dropped.
    #[test]
    fn leave_closes_the_endpoint_and_the_underlay_that_setup_bound() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let config = super::setup_mesh(
                kind,
                super::SetupParams::new(author, embed::SilentSink).max_connections(8),
            )
            .await
            .expect("a loopback mesh sets up");
            let (endpoint, underlay) = leave_and_keep_handles(config).await;
            assert!(endpoint.is_closed(), "the endpoint is closed after leave");
            assert!(
                underlay.expect("the default list has multihop").is_closed(),
                "the underlay is closed after leave"
            );
        });
    }

    // An injected endpoint is the caller's, and it may carry protocols of the caller.
    #[test]
    fn leave_keeps_an_injected_endpoint_and_its_underlay_open() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let injected = injected(PayloadPath::DirectOnly).await;
            let config = setup_with(Vec::new(), injected)
                .await
                .expect("a loopback mesh sets up");
            let (endpoint, underlay) = leave_and_keep_handles(config).await;
            assert!(!endpoint.is_closed(), "the caller's endpoint stays open");
            let underlay = underlay.expect("the injected handle is used");
            assert!(!underlay.is_closed(), "the caller's underlay stays open");
            underlay.close().await;
            endpoint.close().await;
        });
    }

    // A cleaner of old temp files deletes the lock file of a live daemon and leaves its socket. A second start of
    // its nickname on the mesh then takes a new lock, and its bind removes the socket of the live daemon. The start
    // must see the socket that answers, and refuse before it writes a file.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_is_refused_with_no_new_file_while_a_daemon_of_its_nickname_answers_on_the_socket() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Seed};
            use crate::transport::ipc;
            use std::os::unix::fs::PermissionsExt as _;
            use std::os::unix::net::UnixStream;
            let base = TempDir::new("twin-socket");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let name = MeshName::try_new("chat").expect("a name");
            let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
            let mesh = Mesh::try_new(Seed::new([7u8; 32]), name, config).expect("a mesh");
            let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
            let author = Nickname::try_new("twin").expect("a nickname");
            // The live daemon: its socket, bound as a run binds it. Its lock file is gone.
            let _live =
                ipc::bind(base.path(), &id, &author).expect("the socket of the live daemon");
            let socket = ipc::socket_path(base.path(), &id, &author);
            let state = base.path().join("second.json");
            let runtime_base: PathBuf = base.path().to_path_buf();
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base)
                .state_file(state.clone());
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            let refused = matches!(started, Ok(Err(super::SetupError::DaemonRuns { .. })));
            let key_lock_made = super::key_lock_path(&state).exists();
            let key_made = super::key_path(&state).exists();
            let run_made = super::run_path(&state).exists();
            let locks_made = base.path().join("locks").exists();
            let still_answers = UnixStream::connect(&socket).is_ok();
            if let Ok(Ok(set_up)) = started {
                drop(leave_and_keep_handles(set_up).await);
            }
            assert!(
                refused,
                "a start while the daemon answers on its socket was not refused"
            );
            assert!(
                !key_lock_made,
                "a refused start made the lock file of its member key"
            );
            assert!(!locks_made, "a refused start made the locks folder");
            assert!(!key_made, "a refused start made a second member key");
            assert!(!run_made, "a refused start made a second run counter");
            assert!(
                still_answers,
                "the socket of the live daemon stopped answering"
            );
        });
    }

    // A start that waits for the locks folder waits off the runtime: the timers of a runtime on one thread go on.
    // The holder lets the folder go only after 5 ticks of a timer of the runtime, so a wait that stops the runtime
    // gets no tick, and the holder lets go after its own limit.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_waits_for_the_locks_folder_lets_the_runtime_run() {
        use crate::daemon::daemon_lock::DaemonLock;
        use crate::daemon::registry;
        use std::fs::File;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{self, mpsc};
        use std::thread;
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (base, _mesh, id, author) = held_lock_start("folder-wait-runtime");
            let lock_path = registry::daemon_lock_path(base.path(), &id, &author);
            let locks = lock_path.parent().expect("the locks folder").to_path_buf();
            fs::create_dir_all(&locks).expect("the locks folder");
            let folder = File::open(&locks).expect("the locks folder opens");
            folder.lock().expect("the locks folder is locked");
            let (ticked_tx, ticked_rx): (mpsc::Sender<()>, mpsc::Receiver<()>) = mpsc::channel();
            let holder = thread::spawn(move || {
                let ticked = ticked_rx.recv_timeout(Duration::from_secs(3)).is_ok();
                drop(folder.unlock());
                ticked
            });
            // shared by the timer task, which counts, and the test, which reads the count
            let ticks = sync::Arc::new(AtomicUsize::new(0));
            let counted = sync::Arc::clone(&ticks);
            let ticker = tokio::spawn(async move {
                loop {
                    time::sleep(Duration::from_millis(10)).await;
                    if counted.fetch_add(1, Ordering::Relaxed) == 4 {
                        let _sent: Result<(), mpsc::SendError<()>> = ticked_tx.send(());
                    }
                }
            });

            let lock: Option<DaemonLock> =
                super::hold_daemon_lock(Some(base.path()), &id, &author, None)
                    .await
                    .expect("the start takes the lock once the folder is free");

            ticker.abort();
            let ticked_while_held: bool = holder.join().expect("the holder ends");
            drop(lock);
            assert!(
                ticked_while_held,
                "the timers of the runtime stopped while the start waited for the locks folder ({} ticks)",
                ticks.load(Ordering::Relaxed)
            );
        });
    }

    // A caller can drop a start while it waits for the locks folder. The dropped start writes no record into the lock
    // file: a record that names this live process with no lock behind it would make a later start take the lock of
    // a daemon that does not run.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_dropped_while_it_waits_for_the_locks_folder_writes_no_record() {
        use crate::daemon::registry;
        use std::fs::File;
        use std::io;
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (base, _mesh, id, author) = held_lock_start("folder-wait-drop");
            let lock_path = registry::daemon_lock_path(base.path(), &id, &author);
            let locks = lock_path.parent().expect("the locks folder").to_path_buf();
            fs::create_dir_all(&locks).expect("the locks folder");
            let folder = File::open(&locks).expect("the locks folder opens");
            folder.lock().expect("the locks folder is locked");

            let start = super::hold_daemon_lock(Some(base.path()), &id, &author, None);
            let dropped = time::timeout(Duration::from_millis(100), start)
                .await
                .is_err();
            drop(folder.unlock());
            time::sleep(Duration::from_millis(300)).await;

            let record = registry::read_record(&lock_path);
            assert!(dropped, "the start did not wait for the locks folder");
            assert!(
                matches!(&record, Ok(None))
                    || record
                        .as_ref()
                        .is_err_and(|error| error.kind() == io::ErrorKind::NotFound),
                "the dropped start wrote a record into the lock file: {record:?}"
            );
        });
    }

    /// A runtime base, a mesh to join, its id and a nickname, for a start that meets a daemon that holds its lock.
    #[cfg(all(unix, feature = "host"))]
    fn held_lock_start(tag: &str) -> (TempDir, Mesh, MeshId, Nickname) {
        use crate::protocol::{MeshConfig, MeshName, Seed};
        use std::os::unix::fs::PermissionsExt as _;
        let base = TempDir::new(tag);
        fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
            .expect("a private runtime base");
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([8u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let author = Nickname::try_new("twin").expect("a nickname");
        (base, mesh, id, author)
    }

    // A daemon of an in-process driver binds no socket, so only its locks keep a twin out. A start of its nickname
    // with the same state file meets the lock of the member key and the daemon lock: the refusal is the typed one
    // of the daemon lock.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_with_the_state_file_of_a_daemon_that_holds_its_locks_is_refused_as_a_daemon_that_runs()
     {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (base, mesh, id, author) = held_lock_start("twin-lock-same");
            let state = base.path().join("first.json");
            let _daemon_lock =
                super::hold_daemon_lock(Some(base.path()), &id, &author, Some(&state))
                    .await
                    .expect("the first daemon takes its lock");
            let _key_lock = super::hold_member_key(Some(&state))
                .expect("the first daemon takes its member key");
            let runtime_base: PathBuf = base.path().to_path_buf();
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base)
                .state_file(state);
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            let refusal: String = match &started {
                Ok(Err(error)) => format!("{error:?}"),
                Ok(Ok(_)) => "a start".to_owned(),
                Err(_) => "a timeout".to_owned(),
            };
            let refused = matches!(
                &started,
                Ok(Err(super::SetupError::DaemonRuns {
                    mesh: refused_mesh,
                    nickname,
                    holder: super::DaemonHolder::Process(pid),
                    waited: None,
                })) if *refused_mesh == id && nickname.as_str() == "twin" && *pid == process::id()
            );
            if let Ok(Ok(set_up)) = started {
                drop(leave_and_keep_handles(set_up).await);
            }
            assert!(
                refused,
                "a start that meets the held locks of a daemon of its nickname was not refused as that daemon, which runs in this process: {refusal}"
            );
        });
    }

    // A start of the nickname with another state file meets only the daemon lock. It is refused before it writes a
    // member key or a run counter.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_with_another_state_file_beside_a_daemon_that_holds_its_lock_writes_no_member_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (base, mesh, id, author) = held_lock_start("twin-lock-other");
            let first = base.path().join("first.json");
            let _daemon_lock =
                super::hold_daemon_lock(Some(base.path()), &id, &author, Some(&first))
                    .await
                    .expect("the first daemon takes its lock");
            let state = base.path().join("second.json");
            let runtime_base: PathBuf = base.path().to_path_buf();
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base)
                .state_file(state.clone());
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            let refused = matches!(started, Ok(Err(super::SetupError::DaemonRuns { .. })));
            let key_lock_made = super::key_lock_path(&state).exists();
            let key_made = super::key_path(&state).exists();
            let run_made = super::run_path(&state).exists();
            if let Ok(Ok(set_up)) = started {
                drop(leave_and_keep_handles(set_up).await);
            }
            assert!(
                refused,
                "a start beside a daemon that holds its lock was not refused in setup"
            );
            assert!(
                !key_lock_made,
                "a refused start made the lock file of its member key"
            );
            assert!(!key_made, "a refused start made a member key");
            assert!(!run_made, "a refused start made a run counter");
        });
    }

    // A new mesh takes its daemon lock after assemble, once it has the id. A lock that fails there ends the setup,
    // and the setup closes the endpoint and the probes that assemble made: an endpoint that drops with no close makes
    // iroh log an ERROR, which fails the test.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_that_fails_after_assemble_closes_its_endpoint() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::protocol::{MeshConfig, MeshName};
            let (base, _mesh, _id, author) = held_lock_start("lock-after-assemble");
            // A file where the locks folder goes: the lock of the new mesh cannot be taken.
            fs::write(base.path().join("locks"), b"not a folder")
                .expect("a file at the locks path");
            let runtime_base: PathBuf = base.path().to_path_buf();
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base);
            let kind = super::SetupKind::Create {
                name: MeshName::try_new("chat").expect("a name"),
                config: MeshConfig::resolve(&[], None, &[]).expect("a loopback config"),
                advertise: None,
                password: None,
                invite_only: false,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            let failed = matches!(started, Ok(Err(_)));
            if let Ok(Ok(set_up)) = started {
                drop(leave_and_keep_handles(set_up).await);
            }
            assert!(
                failed,
                "a setup whose daemon lock cannot be taken did not fail"
            );
        });
    }

    // A start reads the files at its state path before its first write, so a refused start makes no file there.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_on_a_file_that_no_run_made_is_refused_and_writes_nothing() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::SetupError;
            use crate::protocol::{MeshConfig, MeshName};
            let (base, _mesh, _id, author) = held_lock_start("foreign-state-path");
            let folder = base.path().join("state");
            fs::create_dir(&folder).expect("a folder for the state path");
            let notes = folder.join("s.run");
            fs::write(&notes, "keep me\n").expect("a file that no run wrote");
            let runtime_base: PathBuf = base.path().to_path_buf();
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base)
                .state_file(folder.join("s.json"));
            let kind = super::SetupKind::Create {
                name: MeshName::try_new("chat").expect("a name"),
                config: MeshConfig::resolve(&[], None, &[]).expect("a loopback config"),
                advertise: None,
                password: None,
                invite_only: false,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            match started {
                Ok(Err(SetupError::ForeignFile(refused))) => {
                    assert_eq!(refused.path(), notes, "{refused}");
                }
                other => panic!("no refusal of the file: {:?}", other.map(Result::err)),
            }
            let entries = fs::read_dir(&folder).expect("the folder is there");
            let names: Vec<_> = entries
                .map(|entry| entry.expect("a readable entry").file_name())
                .collect();
            assert_eq!(names, ["s.run"], "the start made a file at the state path");
            assert_eq!(
                fs::read_to_string(&notes).expect("the file is there"),
                "keep me\n",
                "the file that no run wrote changed"
            );
        });
    }

    // A key file that is open to others can be the key that a run wrote, so the key load refuses it, after the key
    // lock. A link or a folder at the key path is no file of a run, so the start refuses it before its first write.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_tells_why_it_refuses_the_file_at_the_key_path() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};

            use crate::daemon::key_file::KeyFile;
            use crate::protocol::{MeshConfig, MeshName};
            struct Case {
                label: &'static str,
                place: fn(&Path),
                said: fn(&Path) -> String,
                left: &'static [&'static str],
            }
            fn no_file_of_a_run(key: &Path, why: &str) -> String {
                format!(
                    "{} {why}, and a start replaces only a file that a run wrote: use another state file, or move \
                     this one away",
                    key.display()
                )
            }
            let cases = [
                Case {
                    label: "loose-key",
                    place: |key| {
                        let of_a_run = KeyFile {
                            seed: &[7; 32],
                            last_run: None,
                        };
                        fs::write(key, of_a_run.encode()).expect("a key file");
                        fs::set_permissions(key, fs::Permissions::from_mode(0o644))
                            .expect("a loose mode");
                    },
                    said: |key| {
                        format!(
                            "the member key file {} is not trusted: group or others can access it; remove it to make \
                             a new member key",
                            key.display()
                        )
                    },
                    left: &["s.key", "s.key.lock"],
                },
                Case {
                    label: "loose-foreign",
                    place: |key| {
                        fs::write(key, "keep me: a file that no run wrote\n").expect("a file");
                        fs::set_permissions(key, fs::Permissions::from_mode(0o644))
                            .expect("a loose mode");
                    },
                    said: |key| no_file_of_a_run(key, "was not written by a run"),
                    left: &["s.key"],
                },
                Case {
                    label: "linked-key",
                    place: |key| {
                        let target = key.with_file_name("elsewhere");
                        let of_a_run = KeyFile {
                            seed: &[9; 32],
                            last_run: None,
                        };
                        fs::write(&target, of_a_run.encode()).expect("a target file");
                        fs::set_permissions(&target, fs::Permissions::from_mode(0o600))
                            .expect("a private mode");
                        symlink(&target, key).expect("a link in place of the key file");
                    },
                    said: |key| no_file_of_a_run(key, "is a link"),
                    left: &["elsewhere", "s.key"],
                },
                Case {
                    label: "folder-key",
                    place: |key| fs::create_dir(key).expect("a folder in place of the key file"),
                    said: |key| no_file_of_a_run(key, "is not a regular file"),
                    left: &["s.key"],
                },
            ];
            for case in cases {
                let label = case.label;
                let (base, _mesh, _id, author) = held_lock_start(label);
                let folder = base.path().join("state");
                fs::create_dir(&folder).expect("a folder for the state path");
                let key = folder.join("s.key");
                (case.place)(&key);
                let held = || {
                    let mode = fs::symlink_metadata(&key)
                        .expect("the file is there")
                        .mode();
                    (mode, fs::read(&key).ok())
                };
                let before = held();
                let runtime_base = base.path().to_path_buf();
                let state_file = folder.join("s.json");
                let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                    .max_connections(8)
                    .runtime_base(runtime_base)
                    .state_file(state_file);
                let kind = super::SetupKind::Create {
                    name: MeshName::try_new("chat").expect("a name"),
                    config: MeshConfig::resolve(&[], None, &[]).expect("a loopback config"),
                    advertise: None,
                    password: None,
                    invite_only: false,
                };

                let started =
                    time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

                let refused = match started {
                    Ok(Err(error)) => error.to_string(),
                    other => panic!("{label}: no refusal: {:?}", other.map(Result::err)),
                };
                assert_eq!(refused, (case.said)(&key), "{label}");
                assert_eq!(held(), before, "{label}: the file at the key path changed");
                let entries = fs::read_dir(&folder).expect("the folder is there");
                let mut names: Vec<_> = entries
                    .map(|entry| entry.expect("a readable entry").file_name())
                    .collect();
                names.sort();
                assert_eq!(names, case.left, "{label}");
            }
        });
    }

    /// A run with no path of its keys writes a readiness file at the default state path of its mesh, and with no owner
    /// it removes the files beside it at its end.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_with_no_keys_path_checks_the_default_state_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::util;
            use std::os::unix::fs::PermissionsExt as _;
            let words = "keep me: a file that no run wrote\n";
            let mut taken = Vec::new();
            for extension in ["json", "key", "run", "run.tmp"] {
                let (base, mesh, id, author) = held_lock_start("default-readiness");
                util::ensure_mesh_runtime_dir(base.path(), id.as_str())
                    .expect("the folder of the mesh");
                let state = super::default_state_path(base.path(), &id, &author);
                let file = state.with_extension(extension);
                fs::write(&file, words).expect("a file that no run wrote");
                fs::set_permissions(&file, fs::Permissions::from_mode(0o600))
                    .expect("a private file");
                let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                    .max_connections(8)
                    .runtime_base(base.path().to_path_buf());
                let kind = super::SetupKind::Join {
                    mesh,
                    password: None,
                };

                let started =
                    time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

                let said = match started {
                    Ok(Err(error)) => error.to_string(),
                    Ok(Ok(set_up)) => {
                        drop(leave_and_keep_handles(set_up).await);
                        "a start".to_owned()
                    }
                    Err(_) => "a timeout".to_owned(),
                };
                let kept = fs::read_to_string(&file).expect("the file is there");
                assert_eq!(kept, words, "{extension}: a setup writes nothing there");
                if !said.contains("a start replaces only a file") {
                    taken.push(format!("{extension}: {said}"));
                }
            }
            assert!(taken.is_empty(), "a file at a default path: {taken:?}");
        });
    }

    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_with_no_keys_path_starts_over_the_files_of_an_earlier_run() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::util;
            use std::os::unix::fs::PermissionsExt as _;
            let (base, mesh, id, author) = held_lock_start("default-earlier-run");
            util::ensure_mesh_runtime_dir(base.path(), id.as_str())
                .expect("the folder of the mesh");
            let state = super::default_state_path(base.path(), &id, &author);
            // the snapshot that a killed run leaves, and the key and the counter of a run that had them
            let key = [[7_u8; 32].as_slice(), [0; 8].as_slice()].concat();
            let run = 1_u64.to_le_bytes();
            let files: [(&str, &[u8]); 3] = [
                ("json", br#"{"ready":true,"last_updated":1}"#),
                ("key", &key),
                ("run", &run),
            ];
            for (extension, contents) in files {
                let file = state.with_extension(extension);
                fs::write(&file, contents).expect("a file of a run");
                fs::set_permissions(&file, fs::Permissions::from_mode(0o600))
                    .expect("a private file");
            }
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(base.path().to_path_buf());
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            match started {
                Ok(Ok(set_up)) => drop(leave_and_keep_handles(set_up).await),
                other => panic!("no start: {:?}", other.map(Result::err)),
            }
        });
    }

    // The check reads each file of a state path by what a run writes there, also a file with the length of a counter
    // or of a key, and it reads the default path of a mesh too.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_on_a_counter_or_a_key_that_no_run_wrote_is_refused_and_keeps_the_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::util;
            use std::os::unix::fs::PermissionsExt as _;
            let mut key = [0u8; 48];
            key[..32].fill(7);
            key[40..].fill(0xff);
            let counter = vec![0xff_u8; 8];
            for (case, extension, contents, in_default_state) in [
                ("number-run", "run", counter.clone(), false),
                ("number-key", "key", key.to_vec(), false),
                ("number-default", "run", counter, true),
            ] {
                let (base, mesh, id, author) = held_lock_start(case);
                let state = if in_default_state {
                    util::ensure_mesh_runtime_dir(base.path(), id.as_str())
                        .expect("the folder of the mesh");
                    super::default_state_path(base.path(), &id, &author)
                } else {
                    base.path().join("s.json")
                };
                let file = state.with_extension(extension);
                fs::write(&file, &contents).expect("a file that no run wrote");
                fs::set_permissions(&file, fs::Permissions::from_mode(0o600))
                    .expect("a private file");
                let runtime_base: PathBuf = base.path().to_path_buf();
                let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                    .max_connections(8)
                    .runtime_base(runtime_base);
                let params = if in_default_state {
                    params.keys_in_default_state(true)
                } else {
                    params.state_file(state)
                };
                let kind = super::SetupKind::Join {
                    mesh,
                    password: None,
                };

                let started =
                    time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

                let said = match started {
                    Ok(Err(error)) => error.to_string(),
                    Ok(Ok(set_up)) => {
                        drop(leave_and_keep_handles(set_up).await);
                        "a start".to_owned()
                    }
                    Err(_) => "a timeout".to_owned(),
                };
                assert!(
                    said.contains("a start replaces only a file"),
                    "{case}: {said}"
                );
                assert_eq!(
                    fs::read(&file).expect("the file is there"),
                    contents,
                    "{case}"
                );
                if !in_default_state {
                    let folder = util::mesh_runtime_dir(base.path(), id.as_str());
                    assert!(
                        !folder.exists(),
                        "{case}: a refused start made the folder of the mesh"
                    );
                }
            }
        });
    }

    // A daemon that crashed leaves its socket file, and nothing listens on it. A restart must go on: only a socket
    // that answers is a live daemon.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_goes_on_past_a_socket_file_that_no_daemon_listens_on() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Seed};
            use crate::transport::ipc;
            use crate::util;
            use std::os::unix::fs::PermissionsExt as _;
            use std::os::unix::net::UnixListener;
            let base = TempDir::new("stale-socket");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let name = MeshName::try_new("chat").expect("a name");
            let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
            let mesh = Mesh::try_new(Seed::new([8u8; 32]), name, config).expect("a mesh");
            let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
            let author = Nickname::try_new("crashed").expect("a nickname");
            util::ensure_mesh_runtime_dir(base.path(), id.as_str()).expect("the mesh folder");
            let socket = ipc::socket_path(base.path(), &id, &author);
            drop(UnixListener::bind(&socket).expect("a socket of a daemon that crashed"));
            assert!(
                Path::new(&socket).exists(),
                "the premise: the socket file stays"
            );
            let runtime_base: PathBuf = base.path().to_path_buf();
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base);
            let kind = super::SetupKind::Join {
                mesh,
                password: None,
            };

            let started =
                time::timeout(Duration::from_secs(20), super::setup_mesh(kind, params)).await;

            let outcome: String = match &started {
                Ok(Ok(_)) => "set up".to_owned(),
                Ok(Err(error)) => format!("refused: {error}"),
                Err(_) => "timed out".to_owned(),
            };
            if let Ok(Ok(set_up)) = started {
                drop(leave_and_keep_handles(set_up).await);
            }
            assert_eq!(
                outcome, "set up",
                "a socket file with no daemon stopped a restart"
            );
        });
    }

    // A node never starts again under its nickname, so the chunk folder that the run opened under
    // the runtime base is of no use after a clean leave.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_clean_leave_removes_the_chunk_folder_of_the_node() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("leave-removes-chunks");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let options = membership::JoinOptions::default();
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let runtime_base = base.path().to_path_buf();
            let params = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(base.path(), &config.mesh.mesh, &config.mesh.author);
            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = node::Node::spawn(
                config,
                membership::MembershipApp::new(inbound_tx),
                None,
                SignalHandling::Leave,
            );
            let deadline = time::Instant::now() + Duration::from_secs(10);
            while !folder.exists() && time::Instant::now() < deadline {
                time::sleep(Duration::from_millis(20)).await;
            }
            assert!(folder.exists(), "the run opens its chunk folder");

            node.leave().await.expect("the node leaves");

            assert!(
                !folder.exists(),
                "a clean leave left the chunk folder {} behind",
                folder.display()
            );
        });
    }

    /// The record line of a daemon that the live process `pid` stands for.
    #[cfg(all(unix, feature = "host"))]
    fn twin_record_line(pid: u32, base: &Path) -> String {
        use crate::daemon::registry::DaemonRecord;
        use crate::protocol::MeshId;
        use crate::util::js_number::JsUint;
        use crate::util::process as system;
        use crate::util::process_start::ProcessStart;
        let ProcessStart::Live(start) = system::start_of(pid) else {
            panic!("the start of pid {pid} could not be read");
        };
        let record = DaemonRecord::new(
            pid,
            JsUint::new(start).expect("a start below the bound"),
            MeshId::from("abcdefghijkmnpqr"),
            Nickname::from("twin"),
            base.join("twin.json"),
        );
        record.to_line().expect("a record line")
    }

    // A cleaner deleted the lock file of a live daemon, and a twin start holds a new lock file at its path. The twin
    // bound the control socket at the same path and uses the same chunk folder, so the end of the first daemon must
    // leave them.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_daemon_whose_lock_file_a_twin_holds_leaves_the_chunk_folder_at_its_end() {
        let guard = ::habilis_network_test_tracing::init();
        guard.allow_warn(
            "habilis_network::lifecycle",
            "another daemon of this nickname holds a new one",
        );
        ::habilis_network_test_tracing::run(guard, async {
            use crate::daemon::registry;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("twin-holds-lock");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let options = membership::JoinOptions::default();
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            let state_file: PathBuf = runtime_base.join("first.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let lock =
                registry::daemon_lock_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = node::Node::spawn(
                config,
                membership::MembershipApp::new(inbound_tx),
                None,
                SignalHandling::Leave,
            );
            let deadline = time::Instant::now() + Duration::from_secs(10);
            while !(folder.exists() && lock.exists()) && time::Instant::now() < deadline {
                time::sleep(Duration::from_millis(20)).await;
            }
            fs::remove_file(&lock).expect("the cleaner deletes the lock file");
            let mut twin_process = process::Command::new("sleep")
                .arg("60")
                .spawn()
                .expect("a process that stands for the twin");
            let twin_lock = fs::File::create(&lock).expect("the twin makes a new lock file");
            twin_lock
                .try_lock()
                .expect("the twin holds the new lock file");
            let twin_record = twin_record_line(twin_process.id(), &runtime_base);
            fs::write(&lock, twin_record).expect("the twin writes its record");

            node.leave().await.expect("the first node leaves");
            drop(twin_process.kill());
            drop(twin_process.wait());

            assert!(
                folder.exists(),
                "the end of the first daemon removed the chunk folder that its twin uses"
            );
        });
    }

    // A caller kept a setup and did not start its run. A cleaner deleted the lock file, and a twin start holds a new
    // lock file at its path. The run of the kept setup must not start beside the twin: it makes no shared file, such
    // as the chunk folder, and it ends with an error.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_run_whose_lock_file_a_twin_took_after_the_setup_does_not_start() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use std::error::Error;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("twin-took-lock");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let options = membership::JoinOptions::default();
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            let state_file: PathBuf = runtime_base.join("first.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let lock =
                registry::daemon_lock_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            fs::remove_file(&lock).expect("the cleaner deletes the lock file");
            let mut twin_process = process::Command::new("sleep")
                .arg("60")
                .spawn()
                .expect("a process that stands for the twin");
            let twin_lock = fs::File::create(&lock).expect("the twin makes a new lock file");
            twin_lock
                .try_lock()
                .expect("the twin holds the new lock file");
            fs::write(&lock, twin_record_line(twin_process.id(), &runtime_base))
                .expect("the twin writes its record");

            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = node::Node::spawn(
                config,
                membership::MembershipApp::new(inbound_tx),
                None,
                SignalHandling::Leave,
            );
            time::sleep(Duration::from_millis(500)).await;
            let made_folder = folder.exists();
            let left = node.leave().await;
            let twin_pid = twin_process.id();
            drop(twin_process.kill());
            drop(twin_process.wait());

            assert!(
                !made_folder,
                "the run made the chunk folder of the twin that holds the new lock file"
            );
            let error =
                left.expect_err("the run started beside the twin that holds the new lock file");
            let mut refusal: String = error.to_string();
            let mut cause: Option<&(dyn Error + 'static)> = error.source();
            while let Some(inner) = cause {
                refusal.push_str(": ");
                refusal.push_str(&inner.to_string());
                cause = inner.source();
            }
            assert!(
                refusal.contains(&format!("(pid {twin_pid})")),
                "the error of the run does not name the twin that holds the new lock file: {refusal}"
            );
        });
    }

    // A twin start holds the locks folder when the run of a kept setup starts, and it takes a new lock file at the
    // path while it holds the folder. The run must not make a shared file before the twin lets go of the folder: it
    // then finds the lock file of the twin at its path, makes no chunk folder, and ends with an error.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_run_waits_for_a_start_that_holds_the_locks_folder_before_it_makes_a_shared_file() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use std::error::Error;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("twin-holds-folder");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let options = membership::JoinOptions::default();
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            let state_file: PathBuf = runtime_base.join("first.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let lock =
                registry::daemon_lock_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let locks_folder = fs::File::open(lock.parent().expect("the lock file has a folder"))
                .expect("the locks folder opens");
            locks_folder
                .try_lock()
                .expect("the twin start holds the locks folder");

            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = node::Node::spawn(
                config,
                membership::MembershipApp::new(inbound_tx),
                None,
                SignalHandling::Leave,
            );
            time::sleep(Duration::from_millis(500)).await;
            fs::remove_file(&lock).expect("the cleaner deletes the lock file");
            let mut twin_process = process::Command::new("sleep")
                .arg("60")
                .spawn()
                .expect("a process that stands for the twin");
            let twin_lock = fs::File::create(&lock).expect("the twin makes a new lock file");
            twin_lock
                .try_lock()
                .expect("the twin holds the new lock file");
            fs::write(&lock, twin_record_line(twin_process.id(), &runtime_base))
                .expect("the twin writes its record");
            let made_folder_while_held = folder.exists();
            locks_folder
                .unlock()
                .expect("the twin start lets go of the locks folder");
            time::sleep(Duration::from_millis(500)).await;
            let made_folder = folder.exists();
            let left = node.leave().await;
            let twin_pid = twin_process.id();
            drop(twin_process.kill());
            drop(twin_process.wait());

            assert!(
                !made_folder_while_held && !made_folder,
                "the run made the chunk folder while a twin start held the locks folder \
                 (made while held: {made_folder_while_held})"
            );
            let error =
                left.expect_err("the run started beside the twin that holds the new lock file");
            let mut refusal: String = error.to_string();
            let mut cause: Option<&(dyn Error + 'static)> = error.source();
            while let Some(inner) = cause {
                refusal.push_str(": ");
                refusal.push_str(&inner.to_string());
                cause = inner.source();
            }
            assert!(
                refusal.contains(&format!("(pid {twin_pid})")),
                "the error of the run does not name the twin that holds the new lock file: {refusal}"
            );
        });
    }

    // The runtime folder keys the chunk folder, the control socket and the tracing log by mesh and
    // nickname, so one runtime base holds one live daemon for each pair. A second start with
    // another state file passes the lock of its state file, and it must not clear the chunk folder
    // of the first.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_second_start_of_the_same_nickname_on_the_mesh_leaves_the_chunk_folder_of_the_first() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::protocol::MeshId;
            use crate::util;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("second-start-chunks");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let set_up = |mesh: Option<String>, state: &str| {
                let runtime_base = runtime_base.clone();
                let state = runtime_base.join(state);
                async move {
                    let options = membership::JoinOptions::default().mesh(mesh);
                    let twin = Nickname::try_new("twin").expect("a valid nickname");
                    let (kind, author) =
                        membership::resolve_kind(&options, Some(twin)).expect("a kind");
                    let params: super::SetupParams =
                        super::SetupParams::new(author, embed::SilentSink)
                            .max_connections(8)
                            .runtime_base(runtime_base.clone())
                            .state_file(state);
                    super::setup_mesh(kind, params).await
                }
            };
            let start = |mesh: Option<String>, state: &str| {
                let runtime_base = runtime_base.clone();
                let setup = set_up(mesh, state);
                async move {
                    let config = setup.await.expect("a loopback mesh sets up");
                    let folder = super::default_chunks_path(
                        &runtime_base,
                        &config.mesh.mesh,
                        &config.mesh.author,
                    );
                    let joined = config.mesh_id().to_string();
                    let (inbound_tx, _inbound_rx) = mpsc::channel(1);
                    let node = node::Node::spawn(
                        config,
                        membership::MembershipApp::new(inbound_tx),
                        None,
                        SignalHandling::Leave,
                    );
                    (node, folder, joined)
                }
            };

            let (first, folder, mesh) = start(None, "first.json").await;
            let deadline = time::Instant::now() + Duration::from_secs(10);
            while !folder.exists() && time::Instant::now() < deadline {
                time::sleep(Duration::from_millis(20)).await;
            }
            let marker = folder.join("marker");
            fs::write(&marker, b"the first run uses this folder").expect("a file in the folder");

            let second = set_up(Some(mesh.clone()), "second.json").await;
            let mesh_id = MeshId::try_new(&mesh).expect("the id of the first mesh");
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let second_folder = super::default_chunks_path(&runtime_base, &mesh_id, &twin);
            assert_eq!(folder, second_folder, "both starts name one chunk folder");
            let cleared_by = time::Instant::now() + Duration::from_secs(2);
            while marker.exists() && time::Instant::now() < cleared_by {
                time::sleep(Duration::from_millis(20)).await;
            }
            let kept = marker.exists();
            let refused = second;
            first.leave().await.expect("the first node leaves");
            let lock = base
                .path()
                .join("locks")
                .join(format!("{}-twin.lock", util::mesh_prefix(&mesh)));

            assert!(lock.exists(), "the lock file stays in the locks folder");
            assert!(
                !base.path().join("second.json").exists(),
                "a start that the lock refuses creates no state file"
            );
            assert!(
                kept,
                "the second start cleared the chunk folder of the first run"
            );
            assert!(
                matches!(refused, Err(super::SetupError::DaemonRuns { .. })),
                "a second daemon of the same nickname on the mesh is refused"
            );
        });
    }

    // A caller kept a setup and did not start its run. A cleaner deleted the lock file, and a twin start made a new
    // lock file at its path and wrote its record, but nobody holds the lock of that file now. The run must not start,
    // and it must not say that a daemon runs: no daemon holds the lock, so the caller can set up again.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_run_whose_lock_file_was_replaced_by_a_free_one_does_not_report_a_daemon() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use std::error::Error;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("twin-left-free-lock");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let options = membership::JoinOptions::default();
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            let state_file: PathBuf = runtime_base.join("first.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let lock =
                registry::daemon_lock_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            fs::remove_file(&lock).expect("the cleaner deletes the lock file");
            let mut twin_process = process::Command::new("sleep")
                .arg("60")
                .spawn()
                .expect("a process that stands for the twin");
            fs::write(&lock, twin_record_line(twin_process.id(), &runtime_base))
                .expect("the twin makes a new lock file with its record, and holds no lock of it");

            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = node::Node::spawn(
                config,
                membership::MembershipApp::new(inbound_tx),
                None,
                SignalHandling::Leave,
            );
            time::sleep(Duration::from_millis(500)).await;
            let made_folder = folder.exists();
            let left = node.leave().await;
            let twin_pid = twin_process.id();
            drop(twin_process.kill());
            drop(twin_process.wait());

            assert!(
                !made_folder,
                "the run made the chunk folder after its lock file was replaced"
            );
            let error = left.expect_err("the run started after its lock file was replaced");
            let mut refusal: String = error.to_string();
            let mut cause: Option<&(dyn Error + 'static)> = error.source();
            while let Some(inner) = cause {
                refusal.push_str(": ");
                refusal.push_str(&inner.to_string());
                cause = inner.source();
            }
            assert!(
                !refusal.contains("already runs")
                    && !refusal.contains(&format!("(pid {twin_pid})")),
                "the run says that a daemon runs, but no daemon holds the new lock file: {refusal}"
            );
            assert!(
                refusal.contains("set up the mesh again"),
                "the error of the run does not tell the caller to set up again: {refusal}"
            );
        });
    }

    // A start that knows its mesh waits for the locks folder that another start or run holds. A run of its nickname
    // binds the control socket in that time, and a cleaner deleted the lock file of that run. The start must not take
    // a new lock file beside the run: it sees the socket under the hold of the folder, and it is refused.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_start_that_waited_for_the_locks_folder_sees_a_socket_bound_in_the_wait() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use crate::transport::ipc;
            use crate::util;
            use std::os::unix::fs::PermissionsExt as _;
            use std::os::unix::net::UnixListener;
            use tokio::task;
            let base = TempDir::new("sfw");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let mesh = known_loopback_mesh(9);
            let mesh_id = MeshId::try_new(&mesh).expect("the id of the mesh");
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let lock = registry::daemon_lock_path(&runtime_base, &mesh_id, &twin);
            let folder_path = lock.parent().expect("the lock file has a folder");
            fs::create_dir(folder_path).expect("the locks folder");
            fs::set_permissions(folder_path, fs::Permissions::from_mode(0o700))
                .expect("a private locks folder");
            let locks_folder = fs::File::open(folder_path).expect("the locks folder opens");
            locks_folder
                .try_lock()
                .expect("another start holds the locks folder");

            let options = membership::JoinOptions::default().mesh(Some(mesh));
            let (kind, author) =
                membership::resolve_kind(&options, Some(twin.clone())).expect("a kind");
            let state_file: PathBuf = runtime_base.join("second.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let start = task::spawn(super::setup_mesh(kind, params));
            time::sleep(Duration::from_millis(500)).await;
            util::ensure_mesh_runtime_dir(&runtime_base, mesh_id.as_str())
                .expect("the folder of the mesh");
            let socket = UnixListener::bind(ipc::socket_path(&runtime_base, &mesh_id, &twin))
                .expect("the run binds its control socket");
            locks_folder
                .unlock()
                .expect("the other start lets go of the locks folder");
            let set_up = start.await.expect("the start ends");
            drop(socket);

            assert!(
                matches!(
                    set_up,
                    Err(super::SetupError::DaemonRuns {
                        holder: super::DaemonHolder::Socket,
                        ..
                    })
                ),
                "a start took the lock beside a run that answers on its control socket"
            );
        });
    }

    // A run waits for the locks folder before it makes a shared file, and another start holds that folder. The caller
    // leaves the node in that wait. The run must see the quit, close the endpoints of its setup, and end: the leave
    // returns at once, and does not abort a run that is still in the wait.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_leave_ends_a_run_that_waits_for_the_locks_folder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("quit-in-folder-wait");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let options = membership::JoinOptions::default();
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            let state_file: PathBuf = runtime_base.join("first.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let lock =
                registry::daemon_lock_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let locks_folder = fs::File::open(lock.parent().expect("the lock file has a folder"))
                .expect("the locks folder opens");
            locks_folder
                .try_lock()
                .expect("another start holds the locks folder");

            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = node::Node::spawn(
                config,
                membership::MembershipApp::new(inbound_tx),
                None,
                SignalHandling::Leave,
            );
            time::sleep(Duration::from_millis(300)).await;
            let asked = time::Instant::now();
            let left = node.leave().await;
            let took = asked.elapsed();
            let made_folder = folder.exists();
            drop(locks_folder);

            assert!(
                left.is_ok() && took < Duration::from_secs(5),
                "the leave of a run in the wait for the locks folder took {took:?} and gave {left:?}"
            );
            assert!(
                !made_folder,
                "the run made the chunk folder while another start held the locks folder"
            );
        });
    }

    // The run checks its lock file under the hold of the locks folder, and it must keep that hold until it made its
    // shared files. A twin start tries the folder right after the check, while the run seeds its state file, which
    // comes before the chunk folder: the try must fail. A run that let go of the hold right after the check would let
    // the twin take a new lock file at the path before the run made the chunk folder.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_twin_cannot_take_the_locks_folder_between_the_check_of_a_run_and_its_shared_files() {
        use crate::daemon::app::NodeDriver;
        use crate::daemon::handler_ctx::HandlerCtx;
        use crate::daemon::state::EventLoopState;
        use crate::daemon::state_file::StateFile;
        use crate::gossip::app::{AppClass, InboundApp, NodeApp};
        use crate::protocol::messages::Authored;
        use std::sync::{Mutex, mpsc as std_mpsc};

        /// An app that stops the run where it seeds the state file, after the check of the lock file and before the
        /// chunk folder. It says that the run is there, and lets the run go on when the twin is done.
        struct PausedAtStateFile {
            reached: std_mpsc::Sender<()>,
            resume: Mutex<std_mpsc::Receiver<()>>,
        }

        #[async_trait::async_trait]
        impl NodeApp for PausedAtStateFile {
            fn classify(&self, _message: &Authored) -> AppClass {
                AppClass::BEAT.union(AppClass::VALID)
            }

            async fn on_app_frame(
                &mut self,
                _frame: InboundApp<'_>,
                _state: &mut EventLoopState,
                _context: &HandlerCtx<'_>,
            ) -> bool {
                false
            }
        }

        #[async_trait::async_trait]
        impl NodeDriver for PausedAtStateFile {
            type Session = ();
            type Http = ();
            type Ipc = ();

            fn init_state_file(&self, _state_file: Option<&StateFile>) {
                let _ = self.reached.send(());
                if let Ok(resume) = self.resume.lock() {
                    let _ = resume.recv_timeout(Duration::from_secs(10));
                }
            }
        }

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("twin-after-check");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let options = membership::JoinOptions::default();
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            let state_file: PathBuf = runtime_base.join("first.json");
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let config = super::setup_mesh(kind, params)
                .await
                .expect("a loopback mesh sets up");
            let folder =
                super::default_chunks_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let lock =
                registry::daemon_lock_path(&runtime_base, &config.mesh.mesh, &config.mesh.author);
            let locks_folder = fs::File::open(lock.parent().expect("the lock file has a folder"))
                .expect("the locks folder opens");

            let (reached_tx, reached_rx) = std_mpsc::channel();
            let (resume_tx, resume_rx) = std_mpsc::channel();
            // The run stops on the thread of the runtime, so the twin tries the folder on a thread of its own.
            let twin_start = thread::spawn(move || {
                let reached = reached_rx.recv_timeout(Duration::from_secs(10)).is_ok();
                let taken = reached && locks_folder.try_lock().is_ok();
                let made_folder = folder.exists();
                drop(locks_folder);
                let _ = resume_tx.send(());
                (reached, taken, made_folder)
            });
            let node = node::Node::spawn(
                config,
                PausedAtStateFile {
                    reached: reached_tx,
                    resume: Mutex::new(resume_rx),
                },
                None,
                SignalHandling::Leave,
            );
            while !twin_start.is_finished() {
                time::sleep(Duration::from_millis(20)).await;
            }
            let (reached, taken, made_folder) = twin_start.join().expect("the twin start ends");
            let left = node.leave().await;

            assert!(
                reached && !made_folder,
                "the run did not stop between its check and its chunk folder (stopped: {reached}, \
                 folder made: {made_folder})"
            );
            assert!(
                !taken,
                "a twin took the locks folder after the run checked its lock file and before it made its shared \
                 files"
            );
            left.expect("the node leaves");
        });
    }

    /// The id of a loopback mesh that no run serves, for a start that knows its mesh.
    #[cfg(all(unix, feature = "host"))]
    fn known_loopback_mesh(seed: u8) -> String {
        use crate::protocol::{MeshConfig, MeshName, Seed};
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let name = MeshName::try_new("twin-mesh").expect("a valid mesh name");
        let mesh = Mesh::try_new(Seed::new([seed; 32]), name, config).expect("a loopback mesh");
        mesh.to_string()
    }

    // A start that knows its mesh takes the daemon lock first and writes its record. A later step of the setup
    // fails, so no daemon runs: the lock file must not keep a record that names this live process.
    #[cfg(all(unix, feature = "host"))]
    #[test]
    fn a_setup_that_fails_after_it_took_the_daemon_lock_leaves_no_record() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::daemon::registry;
            use std::os::unix::fs::PermissionsExt as _;
            let base = TempDir::new("failed-setup-record");
            fs::set_permissions(base.path(), fs::Permissions::from_mode(0o700))
                .expect("a private runtime base");
            let runtime_base = base.path().to_path_buf();
            let mesh = known_loopback_mesh(7);
            let options = membership::JoinOptions::default().mesh(Some(mesh.clone()));
            let twin = Nickname::try_new("twin").expect("a valid nickname");
            let (kind, author) = membership::resolve_kind(&options, Some(twin)).expect("a kind");
            // Nothing makes the folder of a state file, so the setup fails after it took the daemon lock.
            let state_file: PathBuf = runtime_base.join("missing").join("first.json");
            let mesh_id = MeshId::try_new(&mesh).expect("the id of the mesh");
            let lock = registry::daemon_lock_path(&runtime_base, &mesh_id, &author);
            let params: super::SetupParams = super::SetupParams::new(author, embed::SilentSink)
                .max_connections(8)
                .runtime_base(runtime_base.clone())
                .state_file(state_file);
            let set_up = super::setup_mesh(kind, params).await;
            let record = registry::read_record(&lock);

            assert!(
                set_up.is_err(),
                "a setup with no folder for its state file did not fail"
            );
            assert!(
                matches!(record, Ok(None)),
                "the lock file of a failed setup keeps a record of this process: {record:?}"
            );
        });
    }
}

// The browser build of `build_member_endpoint` is the one that runs without `host`. A native test
// binary built without `host` runs it, with no IP on the node, as a browser would.
#[cfg(all(test, feature = "multihop", not(feature = "host")))]
mod browser_tests {
    use crate::protocol::meshes::{Lookup, Transport};

    #[test]
    fn a_browser_member_has_a_multihop_handle_with_the_link_cost_of_a_browser() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay_url, _relay) = crate::lookup::test_relay::spawn_plain()
                .await
                .expect("a local relay");
            let options = crate::membership::JoinOptions {
                transport: vec![Transport::WebRtc, Transport::Multihop],
                lookup: vec![Lookup::Relay],
                relay_urls: vec![relay_url.to_string()],
                ..crate::membership::JoinOptions::default()
            };
            let (kind, author) = crate::membership::resolve_kind(&options, None).expect("a kind");
            let mut config = super::setup_mesh(
                kind,
                super::SetupParams::new(author, crate::embed::SilentSink)
                    .max_connections(8)
                    .transports(crate::lookup::TransportOpts {
                        udp: false,
                        ..crate::lookup::TransportOpts::default()
                    }),
            )
            .await
            .expect("a mesh sets up");
            assert_eq!(
                config
                    .transports
                    .multihop
                    .as_ref()
                    .expect("a multihop handle")
                    .link_cost(),
                habilis_network_iroh_multihop_transport::HandleConfig::for_browser().link_cost,
                "a browser member's multihop handle carries the browser link floor"
            );
            // The router closes the endpoint that it serves on. The handle closes the underlay, the
            // WebRTC leg of the underlay has an endpoint of its own, and so has the startup rung probe.
            if let Some(probe) = config.rendezvous.rung_probe.take() {
                probe.stop_and_wait().await;
            }
            config.router.shutdown().await.expect("the router stops");
            if let Some(handle) = config.multihop.as_ref() {
                handle.close().await;
            }
            if let Some(leg) = config.underlay_webrtc.as_ref() {
                leg.endpoint.close().await;
            }
            config.endpoint.close().await;
        });
    }
}
