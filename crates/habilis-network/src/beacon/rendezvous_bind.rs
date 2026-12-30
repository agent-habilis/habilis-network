use std::future;

use crate::lookup::AddressBook;
use iroh::{Endpoint, EndpointId};
use n0_future::task::{self, JoinHandle};
use tokio::sync::oneshot;

use crate::util::clock::Instant;
use crate::util::tuning::RENDEZVOUS_CLOSE;

use crate::lookup::{EndpointRole, LanService, TransportHandles, await_close, build_endpoint};
use crate::protocol::meshes::{LookupOpts, RelayChoice};

use super::{
    RendezvousLane, RendezvousParams, RungRead, RungWatch, Walk, beacon_lookups, rung_is_busy,
    rung_ladder,
};

use crate::{lookup, transport};
/// The role of the beacon of a mesh that is configured with `lookups`. The relay lookup that the mesh is configured
/// with decides what the beacon publishes to the DHT, and not the rung that it homes on at the moment: with every
/// probe of the startup failed there is no rung, and a beacon that read that as "no relay lookup" would publish the
/// private addresses of its host on a mesh that has a relay lookup.
fn beacon_role(lookups: &LookupOpts) -> EndpointRole {
    if let RelayChoice::Disabled = lookups.relay_lookup {
        EndpointRole::BeaconWithoutRelay
    } else {
        EndpointRole::Beacon
    }
}

/// The transports of the beacon of a public rendezvous. It carries a `WebRTC` handle, so the handles do not
/// tell that it is the beacon, and the role says it: only the beacon publishes the rendezvous to the DHT.
fn public_beacon_handles(
    configured: &LookupOpts,
    webrtc: &habilis_network_iroh_webrtc_transport::WebRtcHandle,
    admission: &transport::SignalAdmission,
) -> TransportHandles {
    TransportHandles {
        webrtc: Some(webrtc.clone()),
        admission: Some(admission.clone()),
        role: beacon_role(configured),
        mesh_relays: Some(configured.relay_lookup.clone()),
        ..TransportHandles::default()
    }
}

/// Build the public rendezvous endpoint (ephemeral port, carrying `WebRTC` + `SignalAdmission`).
/// Safe to run on a background task off the event loop.
pub(crate) async fn build_public_rendezvous_endpoint(
    params: &RendezvousParams,
    node: EndpointId,
) -> Option<(Endpoint, RendezvousLane)> {
    params.beacon_begun.set();
    let lookups = beacon_lookups(params);
    // A public rendezvous carries the `WebRTC` transport and answers JSEP: a browser-shaped peer
    // has no IP to punch with, so on a mesh whose relay is lookup only the data channel is the
    // only path its rendezvous link can ever be admitted on.
    let webrtc = lookup::build_webrtc_handle(params.secret.public());
    // Made before the endpoint: the endpoint reports its connections to it from the first
    // handshake on.
    let admission = transport::SignalAdmission::of_the_beacon(node);
    let transport_handles = TransportHandles {
        options: params.bind_options,
        lan_service: LanService::Mesh(params.topic_id),
        ..public_beacon_handles(&params.lookups, &webrtc, &admission)
    };
    let endpoint = build_endpoint(
        &lookups,
        Some(params.secret.clone()),
        None,
        Vec::new(),
        transport_handles,
    )
    .await
    .ok();
    if endpoint.is_some() {
        tracing::info!(target: "habilis_network::beacon", node = %node.fmt_short(), "beacon assumed: bound public rendezvous endpoint (ephemeral port)");
    } else {
        tracing::debug!(target: "habilis_network::beacon", "public beacon endpoint build failed; next tick retries");
    }
    endpoint.map(|endpoint| (endpoint, Some((webrtc, admission))))
}

/// Build the rendezvous endpoint (see module docs for the one-beacon /
/// claim-if-free / identity-probe rationale). Public: one
/// ephemeral-port endpoint. Private: bind the first **free** ladder
/// rung; on `AddrInUse`, probe — *ours* ⇒ `None` (stay a peer),
/// *foreign* ⇒ next rung. `None` also covers public build failure /
/// every rung foreign-squatted (≈0); the next tick retries.
pub(crate) async fn build_rendezvous_endpoint(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    rungs: &mut RungWatch,
) -> Walk {
    params.beacon_begun.set();
    let node = peer.id();
    if params.answers_jsep() {
        return match build_public_rendezvous_endpoint(params, node).await {
            Some((endpoint, lane)) => Walk::Bound(endpoint, lane),
            None => Walk::Nothing,
        };
    }
    let lookups = beacon_lookups(params);
    // The private ladder. The walk is instant: it binds a free rung when every lower rung is
    // foreign (by answer, or by silence for the whole window), reads what the probe tasks
    // reported about the busy ones, and asks for what it does not know.
    let now = Instant::now();
    let ladder: Vec<(usize, u16)> = params.bind_ports.iter().copied().enumerate().collect();
    for (index, port) in ladder {
        // The bind is what says that a rung is free, rung by rung: it is instant, and the answer
        // of a socket check could differ from it. A rung that does not bind is read.
        match build_endpoint(
            &lookups,
            Some(params.secret.clone()),
            Some(port),
            Vec::new(),
            TransportHandles {
                role: beacon_role(&params.lookups),
                options: params.bind_options,
                lan_service: LanService::Mesh(params.topic_id),
                ..TransportHandles::default()
            },
        )
        .await
        {
            Ok(endpoint) => {
                tracing::info!(target: "habilis_network::beacon", node = %node.fmt_short(), port, "beacon assumed: bound rendezvous ladder rung");
                rungs.forget();
                rungs.clear_foreign(port);
                // No `WebRTC` on the ladder: a loopback mesh has no browsers.
                return Walk::Bound(endpoint, None);
            }
            Err(error) => {
                tracing::trace!(target: "habilis_network::beacon", node = %node.fmt_short(), port, %error, "rung does not bind: read it");
            }
        }
        match rungs.reading(port, now) {
            RungRead::Ours => {
                tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), port, "rung already serves our beacon; staying peer");
                return Walk::Rival(port);
            }
            RungRead::Foreign | RungRead::SilentLongEnough => {
                tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), port, "rung held by a foreign mesh, or silent for the whole window; trying next rung");
                rungs.mark_foreign(port);
                rung_ladder::forget_rungs(params, peer, peer_book, |rung| rung == port).await;
            }
            RungRead::Silent => {
                if rungs.refused(port) {
                    rung_ladder::forget_rungs(params, peer, peer_book, |rung| rung == port).await;
                }
                // A silent rung is not put in the book: nobody proved it to be ours, and a foreign
                // beacon on a loaded host reads silent before it reads foreign. The walk waits for
                // the reading to go stale and asks again, so that a rung that stays silent is bound
                // only once it has been silent for the whole window.
                tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), port, "rung says nothing; staying peer for now");
                return Walk::Nothing;
            }
            RungRead::Unknown => {
                // This rung is asked, and so is every later rung that looks busy: eight silent
                // rungs are resolved in one window, not eight. The socket check only picks the
                // rungs to ask early; the walk itself binds or reads one rung at a time.
                rungs.ask(params, node, port, true);
                for &later_port in &params.bind_ports[index + 1..] {
                    if rung_is_busy(later_port)
                        && rungs.reading(later_port, now) == RungRead::Unknown
                    {
                        rungs.ask(params, node, later_port, true);
                    }
                }
                return Walk::Nothing;
            }
        }
    }
    tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), "no rendezvous ladder rung taken; staying peer");
    if params.bind_ports.is_empty() {
        Walk::Nothing
    } else {
        Walk::NoRung
    }
}

/// Whether an off-loop public rendezvous bind is standing up a fresh beacon or rebinding an
/// existing one (make-before-break).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindKind {
    /// Claiming when the node currently holds no live beacon.
    Claim,
    /// Rebinding while keeping the existing beacon alive until the new one is bound.
    Rebind,
}

/// The completed result of an off-loop public rendezvous bind.
pub(crate) struct BindOutcome {
    pub(crate) kind: BindKind,
    pub(crate) built: Option<(Endpoint, RendezvousLane)>,
    pub(crate) stale: bool,
}

/// An in-flight public rendezvous endpoint bind running off the event loop so slow relay/DHT
/// binds never stall gossip, IPC, or graceful leave.
#[must_use]
pub(crate) struct RendezvousBind {
    kind: BindKind,
    stale: bool,
    rx: oneshot::Receiver<Option<(Endpoint, RendezvousLane)>>,
    cancel: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl RendezvousBind {
    /// Mark this in-flight bind stale (e.g. after `shed_beacon` or `release_to_rival`) so its
    /// endpoint is closed instead of installed when the task finishes.
    pub(crate) fn mark_stale(&mut self) {
        self.stale = true;
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
    }

    /// Cancel the in-flight bind and wait (bounded by [`RENDEZVOUS_CLOSE`]) for any bound endpoint
    /// to close cleanly — the teardown counterpart to `RivalProbe::abort_and_close`.
    pub(crate) async fn abort_and_close(mut self) {
        self.mark_stale();
        await_close(RENDEZVOUS_CLOSE, "rendezvous-bind endpoint", &mut self.task).await;
        if let Ok(Some((endpoint, _))) = self.rx.try_recv() {
            await_close(
                RENDEZVOUS_CLOSE,
                "rendezvous-bind endpoint",
                endpoint.close(),
            )
            .await;
        }
    }
}

impl Drop for RendezvousBind {
    fn drop(&mut self) {
        let _ = self.cancel.take();
        if let Ok(Some((endpoint, _))) = self.rx.try_recv() {
            drop(super::rendezvous::spawn_bounded_close(
                RENDEZVOUS_CLOSE,
                async move {
                    endpoint.close().await;
                },
            ));
        }
    }
}

/// Spawn a public rendezvous endpoint bind off the event loop. The task always awaits
/// `build_public_rendezvous_endpoint` to completion (never dropping a half-built endpoint), and
/// closes the endpoint itself if cancelled or if the receiver was dropped.
pub(crate) fn spawn_public_bind(
    params: &RendezvousParams,
    node: EndpointId,
    kind: BindKind,
) -> RendezvousBind {
    let params = params.clone();
    let (tx, rx) = oneshot::channel();
    let (stop_tx, mut stop_rx) = oneshot::channel();
    let task = task::spawn(async move {
        let built = build_public_rendezvous_endpoint(&params, node).await;
        let is_cancelled = !matches!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        if is_cancelled {
            if let Some((endpoint, _)) = built {
                await_close(
                    RENDEZVOUS_CLOSE,
                    "rendezvous-bind endpoint",
                    endpoint.close(),
                )
                .await;
            }
            let _ = tx.send(None);
            return;
        }
        if let Err(Some((endpoint, _))) = tx.send(built) {
            await_close(
                RENDEZVOUS_CLOSE,
                "rendezvous-bind endpoint",
                endpoint.close(),
            )
            .await;
        }
    });
    RendezvousBind {
        kind,
        stale: false,
        rx,
        cancel: Some(stop_tx),
        task,
    }
}

/// Close a stale rendezvous endpoint bounded by [`RENDEZVOUS_CLOSE`] on a background task.
pub(crate) fn spawn_bounded_endpoint_close(endpoint: Endpoint) -> oneshot::Receiver<()> {
    super::rendezvous::spawn_bounded_close(RENDEZVOUS_CLOSE, async move {
        endpoint.close().await;
    })
}

/// Await the in-flight public rendezvous bind, or pend forever when none is running — the
/// `select!` arm counterpart to `beacon::probe_outcome`.
pub(crate) async fn bind_outcome(pending: &mut Option<RendezvousBind>) -> BindOutcome {
    let Some(active) = pending.as_mut() else {
        return future::pending().await;
    };
    let kind = active.kind;
    let built = (&mut active.rx).await.ok().flatten();
    let stale = active.stale;
    *pending = None;
    BindOutcome { kind, built, stale }
}

#[cfg(all(test, feature = "host"))]
mod tests {
    #[cfg(feature = "iroh-test-utils")]
    use crate::beacon::DoorPlan;
    #[cfg(feature = "iroh-test-utils")]
    use crate::lookup::AddressBook;
    use iroh::SecretKey;
    #[cfg(feature = "iroh-test-utils")]
    use iroh_gossip::proto::TopicId;
    #[cfg(feature = "iroh-test-utils")]
    use tokio::sync::mpsc;

    use crate::lookup::{self, EndpointRole};
    use crate::protocol::meshes::{LookupOpts, RelayChoice};
    #[cfg(feature = "iroh-test-utils")]
    use crate::testing;
    use crate::transport;

    /// The beacon of a public rendezvous carries a `WebRTC` handle and is the beacon still: a role that
    /// the handles do not give is lost, and then the DHT publish does not run on the public path.
    #[test]
    fn the_beacon_of_a_public_rendezvous_has_the_beacon_role() {
        let _guard = ::habilis_network_test_tracing::init();
        let webrtc = lookup::build_webrtc_handle(SecretKey::generate().public());
        let holder = SecretKey::generate().public();
        let admission = transport::SignalAdmission::of_the_beacon(holder);
        let configured = LookupOpts::new(RelayChoice::Pinned).dht(true);

        let handles = super::public_beacon_handles(&configured, &webrtc, &admission);

        assert_eq!(
            handles.role,
            EndpointRole::Beacon,
            "the public beacon has the beacon role, whatever transports it carries"
        );
        assert!(
            handles.webrtc.is_some(),
            "it still carries the WebRTC handle"
        );
    }

    /// A public rendezvous that listens on this host only.
    #[cfg(feature = "iroh-test-utils")]
    fn params_on_loopback() -> super::RendezvousParams {
        let secret = SecretKey::generate();
        super::RendezvousParams {
            doors: DoorPlan::none(),
            topic_id: TopicId::from_bytes([7u8; 32]),
            id: secret.public(),
            secret,
            bind_ports: Vec::new(),
            lookups: LookupOpts::new(RelayChoice::Pinned),
            bind_options: lookup::TransportOpts::default().bind(lookup::Bind::Loopback),
            relay_transport: transport::PayloadPath::DirectOnly,
            bootstrap_relay: Some("https://relay.example/".parse().expect("a relay URL")),
            rung_tx: mpsc::unbounded_channel().0,
            beacon_begun: transport::BeaconBegun::default(),
        }
    }

    /// The rendezvous endpoint of a node that listens on this host only listens there too: it is
    /// an endpoint of the node, and a public rendezvous names a relay, not a bind.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn the_rendezvous_endpoint_of_a_node_that_binds_loopback_binds_loopback() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (reports, _arrivals) = mpsc::unbounded_channel();
            let params = params_on_loopback();
            let peer = lookup::build_peer_endpoint(&LookupOpts::loopback())
                .await
                .expect("a loopback peer endpoint");
            let book = AddressBook::default();
            let mut rungs = super::RungWatch::new(reports);

            let walk = super::build_rendezvous_endpoint(&params, &peer, &book, &mut rungs).await;

            let super::Walk::Bound(endpoint, _lane) = walk else {
                panic!("the public rendezvous binds");
            };
            let sockets = endpoint.bound_sockets();
            endpoint.close().await;
            peer.close().await;
            assert!(
                sockets.iter().all(|socket| socket.ip().is_loopback()),
                "the rendezvous endpoint of a loopback node listens on loopback only: {sockets:?}"
            );
        });
    }

    /// **The beacon remembers no round that ended.** It answers offers and makes none, so nothing reads how a round
    /// ended, and each run of a browser is a new peer.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn the_beacon_of_a_public_rendezvous_remembers_no_round_that_ended() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let params = params_on_loopback();
            let bound = super::build_public_rendezvous_endpoint(&params, params.id).await;
            let (endpoint, lane) = bound.expect("the public rendezvous binds");
            let (webrtc, admission) = lane.expect("a public beacon answers offers");

            for seed in 1..=3 {
                let peer = testing::endpoint_id(seed);
                let round = admission.try_admit(peer, &webrtc).expect("a round");
                round.note_failed();
                drop(round);
                admission.note_success(peer);
            }

            assert_eq!(admission.remembered_rounds(), 0, "after 3 peers");
            endpoint.close().await;
        });
    }

    /// The role follows the relay lookup that the mesh is configured with. The beacon of a mesh with a relay
    /// lookup that has no rung at the moment (every probe of the startup failed) is still the beacon of a mesh
    /// with a relay lookup: it does not publish the addresses of its host.
    #[test]
    fn the_role_of_the_beacon_follows_the_configured_relay_lookup_and_not_its_current_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        let url: iroh::RelayUrl = "https://relay.example/".parse().expect("a relay URL");
        let configured = [
            (RelayChoice::Pinned, EndpointRole::Beacon),
            (RelayChoice::Custom(vec![url]), EndpointRole::Beacon),
            (RelayChoice::Disabled, EndpointRole::BeaconWithoutRelay),
        ];

        for (relay, role) in configured {
            let lookups = LookupOpts::new(relay.clone()).dht(true);
            assert_eq!(super::beacon_role(&lookups), role, "{relay:?}");
        }
    }
}
