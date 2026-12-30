//! Re-grafting the peers that fell out of the view.

use super::candidacy::{Candidacy, Hold, Holds, Pass, pick_in_first_group};
use super::grafts;

use iroh::EndpointId;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::{DirectState, EventLoopState};
use crate::transport::{UdpTransport, webrtc};
use crate::util::clock::Instant;

use crate::transport;
/// Graft again the proven peers whose link went down about a second ago (see
/// [`EventLoopState::on_link_loss`]). The reclaim ticker calls this, because
/// the heal tick would leave the pair apart for 10 to 15 s.
pub(crate) async fn regraft_due(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    for peer in state.take_regrafts_due(Instant::now()) {
        if state.member_address_of(peer).is_none() {
            continue;
        }
        state.note_relink(peer, Instant::now());
        let address = state.register_addresses(peer);
        tracing::debug!(target: transport::LOG_TARGET, %peer, "the link went down: grafting the proven peer again");
        if grafts::ensure_direct(state, context, peer, &address) == grafts::Ensured::Graft {
            grafts::graft_proven(state, context, peer).await;
        }
    }
}

/// The member that the fill tick grafts next, among the free ones: a member that
/// is not linked, not the rendezvous and not on its relink cooldown. The natives
/// come before every browser, each group ordered by id, and `pick` indexes the
/// first group and wraps. A fixed pick would send every member below G to the
/// same few peers, and a full peer evicts a random neighbor on each join, so the
/// caller passes a random one. `None` once the active view holds `max_connections` (G)
/// peers, or when nobody is free.
pub(crate) fn next_fill(
    state: &EventLoopState,
    max_connections: usize,
    rendezvous_id: EndpointId,
    now: Instant,
    pick: usize,
) -> Option<iroh::EndpointAddr> {
    if state.linked_endpoints.len() >= max_connections {
        return None;
    }
    let mut free: Vec<iroh::EndpointAddr> = candidates_of(state, rendezvous_id, now, Pass::Fill);
    free.sort_unstable_by_key(|address| {
        (webrtc::lane_needs::needs_webrtc_lane(address), address.id)
    });
    let lanes: Vec<bool> = free
        .iter()
        .map(webrtc::lane_needs::needs_webrtc_lane)
        .collect();
    let index = pick_in_first_group(&lanes, pick)?;
    free.into_iter().nth(index)
}

/// The facts that a pass reads of one known member.
fn holds_of(
    state: &EventLoopState,
    address: &iroh::EndpointAddr,
    rendezvous_id: EndpointId,
    now: Instant,
) -> Holds {
    let direct = state.direct.get(&address.id);
    let has_session = state
        .webrtc
        .as_ref()
        .is_some_and(|handle| handle.has_session(&address.id));
    let pending = matches!(direct, Some(DirectState::Pending(_)))
        && !rides_its_session(address, state.local_udp_transport, has_session);
    Holds::holding([
        (Hold::Rendezvous, address.id == rendezvous_id),
        (Hold::Linked, state.linked_endpoints.contains(&address.id)),
        (Hold::Pending, pending),
        (Hold::Cooldown, state.relink_on_cooldown(address.id, now)),
        (Hold::Blocked, state.graft_blocked(address.id, now)),
        (Hold::Unproven, transport::send::unproven(address.id, state)),
    ])
}

/// Whether a pair rides a lane and holds its session: it is not stuck, as the session carries the
/// proof.
fn rides_its_session(
    address: &iroh::EndpointAddr,
    local_udp_transport: UdpTransport,
    has_session: bool,
) -> bool {
    has_session && webrtc::session_policy::pair_needs_lane(address, local_udp_transport)
}

/// The known members that `pass` asks, in no order.
fn candidates_of(
    state: &EventLoopState,
    rendezvous_id: EndpointId,
    now: Instant,
    pass: Pass,
) -> Vec<iroh::EndpointAddr> {
    let mut members: Vec<iroh::EndpointAddr> = state.member_addresses();
    members.retain(|address| {
        Candidacy::of(holds_of(state, address, rendezvous_id, now), pass) == Candidacy::Candidate
    });
    members
}

/// Graft one member toward G: the gossip active view is a target, not only a
/// cap. The attempt starts the member's relink cooldown, so a member that did
/// not link waits out the window before it is tried again, and the next tick
/// takes the next member.
pub(crate) async fn fill_active_view(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    let now = Instant::now();
    let pick = rand::Rng::random_range(&mut rand::rng(), 0..usize::MAX);
    let Some(address) = next_fill(
        state,
        context.max_connections,
        context.rendezvous_id,
        now,
        pick,
    ) else {
        return;
    };
    graft_one(state, context, address.id, now).await;
}

/// The member that a reclaim tick asks for a link when this node lost every one: the member
/// that the fill tick would pick, and none while the node holds a link or the window is closed.
/// The window does not close the starved `Join` of such a node: it is due 20 s after the first
/// ask, and the window is 6 s long.
pub(crate) fn isolated_candidate(
    state: &EventLoopState,
    max_connections: usize,
    rendezvous_id: EndpointId,
    now: Instant,
    pick: usize,
) -> Option<iroh::EndpointAddr> {
    if state.isolated_join_due(now) {
        return join_pick(state, rendezvous_id, now, pick);
    }
    if !state.isolated_refill_due(now) {
        return None;
    }
    next_fill(state, max_connections, rendezvous_id, now, pick)
}

/// One reclaim tick of a node that lost every link, as a decision: read which `Neighbor` requests
/// went unanswered, then pick the member to ask. The read comes first. A request that nobody
/// answered for `GRAFT_REFUSED_AFTER` makes the `Join` of a starved node due, and a read that only
/// the heal tick made left the `Join` up to a heal interval late. With the read on each reclaim
/// tick, the `Join` goes out within one tick of the end of that wait.
pub(crate) fn isolated_tick(
    state: &mut EventLoopState,
    max_connections: usize,
    rendezvous_id: EndpointId,
    now: Instant,
    pick: usize,
) -> Option<iroh::EndpointAddr> {
    state.settle_graft_backoff(now);
    isolated_candidate(state, max_connections, rendezvous_id, now, pick)
}

/// The member that the starved `Join` of a node with no link goes to: a member that the payload
/// can reach and that is not linked. The `Join` is paced by `STARVED`, so the relink cooldown of the member does
/// not hold it.
fn join_pick(
    state: &EventLoopState,
    rendezvous_id: EndpointId,
    now: Instant,
    pick: usize,
) -> Option<iroh::EndpointAddr> {
    let mut members = candidates_of(state, rendezvous_id, now, Pass::Join);
    members.sort_unstable_by_key(|address| address.id);
    let index = pick.checked_rem(members.len())?;
    members.into_iter().nth(index)
}

/// The candidacy of each known member in `pass`, as `short id=reason` words, for a debug line that names
/// the filter that left a node with nobody to ask. It is the rule of the pass, so the line says
/// `candidate` exactly for the members that the pass asks.
pub(crate) fn candidate_reasons(
    state: &EventLoopState,
    rendezvous_id: EndpointId,
    now: Instant,
    pass: Pass,
) -> String {
    let words: Vec<String> = state
        .member_addresses()
        .iter()
        .map(|address| {
            let candidacy = Candidacy::of(holds_of(state, address, rendezvous_id, now), pass);
            format!("{}={candidacy}", address.id.fmt_short())
        })
        .collect();
    words.join(" ")
}

/// A node that lost every link asks one other known peer per reclaim tick (400 ms) while the
/// fast window is open, with a low priority request that evicts nobody. The lost peers are
/// asked by the regraft, and they are full; the heal tick, 15 s later, was the first attempt to
/// reach a peer with a free slot. The relink cooldown sends each tick to another peer.
pub(crate) async fn refill_isolated(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    let now = Instant::now();
    let pick = rand::Rng::random_range(&mut rand::rng(), 0..usize::MAX);
    let Some(address) = isolated_tick(
        state,
        context.max_connections,
        context.rendezvous_id,
        now,
        pick,
    ) else {
        if state.isolated_refill_due(now) {
            tracing::debug!(
                target: transport::LOG_TARGET,
                local = %context.endpoint.id().fmt_short(),
                members = %candidate_reasons(state, context.rendezvous_id, now, isolated_pass(state, now)),
                "no link left: nobody to ask"
            );
        }
        return;
    };
    tracing::info!(target: transport::LOG_TARGET, peer = %address.id, "no link left: asking another known peer");
    graft_one(state, context, address.id, now).await;
}

/// The pass that a reclaim tick of a node with no link runs: the starved `Join` when it is due, else the fill.
fn isolated_pass(state: &EventLoopState, now: Instant) -> Pass {
    if state.isolated_join_due(now) {
        Pass::Join
    } else {
        Pass::Fill
    }
}

/// Ask `peer` for a link now, and start its relink cooldown.
pub(crate) async fn graft_one(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
    now: Instant,
) {
    state.note_relink(peer, now);
    let address = state.register_addresses(peer);
    tracing::debug!(target: transport::LOG_TARGET, %peer, linked = state.linked_endpoints.len(), "filling the active view");
    if grafts::ensure_direct(state, context, peer, &address) == grafts::Ensured::Graft {
        grafts::graft_proven(state, context, peer).await;
    }
}

/// The peers one `retry_direct` pass probes, in a fixed order.
pub(crate) fn retry_candidates(
    state: &EventLoopState,
    rendezvous_id: EndpointId,
    max_connections: usize,
    distrust_links: bool,
) -> Vec<iroh::EndpointAddr> {
    retry_candidates_at(
        state,
        rendezvous_id,
        max_connections,
        distrust_links,
        Instant::now(),
    )
}

/// [`retry_candidates`] at `now`.
pub(crate) fn retry_candidates_at(
    state: &EventLoopState,
    rendezvous_id: EndpointId,
    max_connections: usize,
    distrust_links: bool,
    now: Instant,
) -> Vec<iroh::EndpointAddr> {
    // A graft is the reason for a session, and none runs at G.
    if !distrust_links && state.linked_endpoints.len() >= max_connections {
        return Vec::new();
    }
    let mut peers = candidates_of(state, rendezvous_id, now, Pass::Retry { distrust_links });
    peers.sort_unstable_by_key(|address| address.id);
    peers
}

/// The members that the pass at the end of a round can offer a session to, at `now`. None at G, as in
/// [`retry_candidates_at`]. A member on its relink cooldown is one of them: a first contact starts the cooldown, and a
/// round that fails during it has no other pass before the alive tick, up to 30 s later.
pub(crate) fn offer_candidates(
    state: &EventLoopState,
    rendezvous_id: EndpointId,
    max_connections: usize,
    now: Instant,
) -> Vec<iroh::EndpointAddr> {
    if state.linked_endpoints.len() >= max_connections {
        return Vec::new();
    }
    candidates_of(state, rendezvous_id, now, Pass::Offer)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::StreamExt as _;
    use iroh::EndpointId;
    use iroh::address_lookup::MemoryLookup;
    use iroh::endpoint::{Connection, presets};
    use iroh::protocol::{AcceptError, ProtocolHandler, Router};
    use iroh_gossip::{
        ALPN, Event, Gossip, GossipReceiver, GossipSender, MembershipConfig, TopicId,
    };
    use tokio::sync::mpsc;
    use tokio::time;

    use super::{
        graft_one, isolated_tick, join_pick, next_fill, offer_candidates, retry_candidates_at,
        rides_its_session,
    };
    use crate::daemon::handler_ctx::HandlerCtx;
    use crate::daemon::state::{DirectState, EventLoopState, JoinAsk};
    use crate::gossip::event::CountingSink;
    use crate::lookup;
    use crate::protocol::identity::Identity;
    use crate::protocol::{MeshId, Nickname};
    use crate::testing::{endpoint_id, fresh_state, nick, test_key};
    use crate::transport::probe::candidacy::Pass;
    use crate::transport::probe::graft_request::{GraftRequest, GraftTarget, graft_request};
    use crate::transport::probe::grafts;
    use crate::transport::{MeshSender, PayloadPath, UdpTransport};
    use crate::util::clock::Instant;
    use crate::util::tuning::{GRAFT_REFUSED_AFTER, RELINK_COOLDOWN, STARVED};

    const MAX_CONNECTIONS: usize = 4;
    const SECOND: Duration = Duration::from_secs(1);
    /// The period of the reclaim tick, in milliseconds.
    const RECLAIM_MILLIS: u64 = 400;

    fn rendezvous() -> EndpointId {
        endpoint_id(1)
    }

    /// A node that links `peers` peers and knows one more member, `candidate`, that it is not
    /// linked to.
    fn state_with_a_member_to_fill(peers: u8) -> EventLoopState {
        let mut state = fresh_state();
        for seed in 10..10 + peers {
            state.linked_endpoints.insert(endpoint_id(seed));
        }
        state.names.insert(test_key("candidate"), nick("candidate"));
        state.bind_peer_endpoint(
            test_key("candidate"),
            nick("candidate"),
            iroh::EndpointAddr::new(endpoint_id(2)),
        );
        state
    }

    /// A node with no UDP reaches every member by a lane, whatever address the member has.
    #[test]
    fn a_node_with_no_udp_rides_the_session_of_a_member_that_has_an_ip_address() {
        let member = iroh::EndpointAddr::new(endpoint_id(2))
            .with_ip_addr("127.0.0.1:4000".parse().expect("an address"));

        let rides = |udp, has_session| rides_its_session(&member, udp, has_session);
        assert!(rides(UdpTransport::Absent, true), "a lane for this node");
        assert!(!rides(UdpTransport::Present, true), "no lane for the pair");
        assert!(!rides(UdpTransport::Absent, false), "no session to ride");
    }

    /// A node with no neighbor whose `Neighbor` request was read as refused asks with a `Join` at
    /// once, and does not wait for `STARVED`. A node with no neighbor and no refusal, and a node
    /// with a neighbor, keep the wait. The pace after the `Join` is the same as for any starved
    /// node. The test shows the rule, with a fixed clock. It does not show that a real mesh reaches
    /// that state and stays there. The first case is a new member at its start: it sends no `Join`.
    #[test]
    fn a_node_with_no_neighbor_and_a_read_refusal_asks_with_a_join_at_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let asked_at = start + SECOND;
        let read_at = asked_at + GRAFT_REFUSED_AFTER;
        let now = read_at + SECOND;
        let candidate = endpoint_id(2);

        let mut fresh = fresh_state();
        fresh.note_link_count(MAX_CONNECTIONS, start);
        assert!(
            !fresh.starved_join_ready(now),
            "a node with no neighbor and no refusal waits for STARVED"
        );

        let mut refused = fresh_state();
        refused.note_link_count(MAX_CONNECTIONS, start);
        refused.graft_backoff.asked(candidate, asked_at);
        refused.settle_graft_backoff(read_at);
        assert!(
            refused.starved_join_ready(now),
            "a node with no neighbor that was refused asks with a Join at once"
        );
        assert!(refused.starved_join_due(now), "the first ask is due");
        assert!(
            !refused.starved_join_ready(now + SECOND),
            "the ask is paced: the next one waits for STARVED"
        );

        let mut linked = state_with_a_member_to_fill(1);
        linked.note_link_count(MAX_CONNECTIONS, start);
        linked.graft_backoff.asked(candidate, asked_at);
        linked.settle_graft_backoff(read_at);
        assert!(
            !linked.starved_join_ready(now),
            "a node with a neighbor waits for STARVED, refused or not"
        );
    }

    /// The fill tick grafts a member while the node holds fewer than G peers.
    #[test]
    fn the_fill_tick_grafts_a_member_at_g_minus_one_peers() {
        let _guard = ::habilis_network_test_tracing::init();
        let state = state_with_a_member_to_fill(3);

        let next = next_fill(&state, MAX_CONNECTIONS, rendezvous(), Instant::now(), 0);

        assert_eq!(
            next.map(|address| address.id),
            Some(endpoint_id(2)),
            "G - 1 peers leave a slot"
        );
    }

    /// The debug line that names why a node has nobody to ask must agree with the fill pass: a member that
    /// the fill picks reads as a candidate. The fill has no `pending` filter, so a member that is
    /// `Pending` and free is picked, and the line did not say so.
    #[test]
    fn the_line_of_a_fill_names_a_pending_member_that_the_fill_picks_as_a_candidate() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = state_with_a_member_to_fill(3);
        state.start_probe(endpoint_id(2));
        let now = Instant::now();

        let picked = next_fill(&state, MAX_CONNECTIONS, rendezvous(), now, 0);
        let line = super::candidate_reasons(&state, rendezvous(), now, Pass::Fill);

        assert_eq!(
            picked.map(|address| address.id),
            Some(endpoint_id(2)),
            "precondition: the fill picks the pending member"
        );
        assert!(
            line.ends_with("=candidate"),
            "the line says {line:?} of a member that the fill picks"
        );
    }

    /// Control: at G peers the view is full.
    #[test]
    fn the_fill_tick_grafts_nobody_at_g_peers() {
        let _guard = ::habilis_network_test_tracing::init();
        let state = state_with_a_member_to_fill(4);

        let next = next_fill(&state, MAX_CONNECTIONS, rendezvous(), Instant::now(), 0);

        assert_eq!(next, None, "G peers fill the view");
    }

    /// The retry of the alive tick asks the unlinked members while the node holds fewer than G
    /// peers, and none at G.
    #[test]
    fn the_retry_asks_a_member_at_g_minus_one_peers_and_none_at_g() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let short = state_with_a_member_to_fill(3);
        let full = state_with_a_member_to_fill(4);

        let asked = retry_candidates_at(&short, rendezvous(), MAX_CONNECTIONS, false, now);
        let none = retry_candidates_at(&full, rendezvous(), MAX_CONNECTIONS, false, now);

        assert_eq!(
            asked.len(),
            1,
            "G - 1 peers leave a slot: the member is asked"
        );
        assert!(none.is_empty(), "G peers fill the view: nobody is asked");
    }

    /// **A member on its relink cooldown is offered a session.** The first contact with a member starts the cooldown.
    /// When the round of that contact failed, the pass at the end of the wait dropped the member, and the next offer
    /// came with the alive tick, up to 30 s later. The retry of the tick asks for a link, so it still leaves the member
    /// out, and neither pass asks one at G peers.
    #[test]
    fn a_member_on_its_cooldown_is_offered_a_session_and_not_asked_for_a_link() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let asked = |peers: u8| {
            let mut state = state_with_a_member_to_fill(peers);
            state.note_relink(endpoint_id(2), now);
            let offered = offer_candidates(&state, rendezvous(), MAX_CONNECTIONS, now);
            let retried = retry_candidates_at(&state, rendezvous(), MAX_CONNECTIONS, false, now);
            (offered.len(), retried.len())
        };
        assert_eq!(asked(3), (1, 0), "(offered, retried) with a free slot");
        assert_eq!(asked(4), (0, 0), "(offered, retried) at G peers");
    }

    /// A starved node whose fallback is due asks a peer that refused it, which the backoff leaves
    /// alone otherwise. The graft that follows sets the relink cooldown (10 s), so the next pass
    /// does not ask the peer again, and the `Join` of that graft stamps the fallback, so the
    /// backoff holds the peer again: the dial of a refusing peer is once per window, as long as
    /// the graft goes out. A peer with no direct path gets no graft and no cooldown, and is
    /// probed on each pass like any relay-only peer. This test pins the bound that exists for a
    /// peer with a direct path; it has no red step, since the bound was there already.
    #[test]
    fn a_starved_node_retries_a_refusing_peer_with_a_direct_path_once_per_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let asked_at = start + STARVED;
        let now = asked_at + GRAFT_REFUSED_AFTER + SECOND;
        let candidate = endpoint_id(2);
        let mut state = state_with_a_member_to_fill(3);
        state.below_target_since = Some(start);
        state.graft_backoff.asked(candidate, asked_at);
        state.settle_graft_backoff(asked_at + GRAFT_REFUSED_AFTER);
        assert!(
            state.starved_join_ready(now),
            "the node is starved, refused and has not fallen back yet"
        );
        let pass = |view: &EventLoopState, at: Instant| {
            retry_candidates_at(view, rendezvous(), MAX_CONNECTIONS, false, at)
        };

        let first = pass(&state, now);
        state.note_relink(candidate, now);
        let during_the_cooldown = pass(&state, now + SECOND);
        assert!(
            state.starved_join_due(now),
            "the graft of the first pass is the fallback"
        );
        let after_the_cooldown = pass(&state, now + RELINK_COOLDOWN + SECOND);

        assert_eq!(
            first.len(),
            1,
            "the fallback is due: the refusing peer is asked"
        );
        assert!(
            during_the_cooldown.is_empty(),
            "the relink cooldown of the graft holds the peer for the next pass"
        );
        assert!(
            after_the_cooldown.is_empty(),
            "the fallback went out: the backoff holds the refusing peer again"
        );
    }

    /// A node on a peerless topic, with the borrows of a `HandlerCtx`, and `max_connections` set.
    struct Node {
        endpoint: iroh::Endpoint,
        _gossip: Gossip,
        sender: MeshSender,
        mesh: MeshId,
        identity: Identity,
        author: Nickname,
        sink: CountingSink,
    }

    impl Node {
        async fn spawn() -> Self {
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .bind()
                .await
                .expect("bind a local endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let topic = gossip
                .subscribe(TopicId::from_bytes([4u8; 32]), vec![])
                .await
                .expect("subscribe to a peerless topic");
            let (gossip_sender, _receiver) = topic.split();
            Self {
                endpoint,
                _gossip: gossip,
                sender: MeshSender::new(gossip_sender),
                mesh: MeshId::from("test"),
                identity: Identity::generate(),
                author: nick("member"),
                sink: CountingSink::new(),
            }
        }

        fn context(&self) -> HandlerCtx<'_> {
            HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: MAX_CONNECTIONS,
                rendezvous_id: rendezvous(),
                external_msg_tx: None,
                sink: &self.sink,
            }
        }
    }

    /// The topic of the nodes of the alive tick tests, the one that [`Node::spawn`] joins.
    fn tick_topic() -> TopicId {
        TopicId::from_bytes([4u8; 32])
    }

    /// A connection that a [`Peer`] accepted, with the control messages that its gossip had
    /// received and sent by then.
    struct Dial {
        from: EndpointId,
        received: u64,
        sent: u64,
    }

    /// The gossip of a [`Peer`] behind the router, which reports each connection.
    #[derive(Debug)]
    struct Watched {
        gossip: Gossip,
        dials: mpsc::UnboundedSender<Dial>,
    }

    impl ProtocolHandler for Watched {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let counters = self.gossip.metrics();
            let dial = Dial {
                from: connection.remote_id(),
                received: counters.msgs_ctrl_recv.get(),
                sent: counters.msgs_ctrl_sent.get(),
            };
            // The receiver is a field of the `Peer`, which reads it only in `answered`: the send
            // fails only when the peer is gone.
            let _unwatched = self.dials.send(dial);
            ProtocolHandler::accept(&self.gossip, connection).await
        }
    }

    /// A gossip node on the topic, with a view of `view` neighbors.
    struct Peer {
        endpoint: iroh::Endpoint,
        gossip: Gossip,
        dials: mpsc::UnboundedReceiver<Dial>,
        _router: Router,
        _sender: GossipSender,
        events: GossipReceiver,
    }

    impl Peer {
        async fn spawn(view: usize, bootstrap: Vec<EndpointId>, known: Option<&Peer>) -> Self {
            let book = MemoryLookup::new();
            if let Some(peer) = known {
                book.add_endpoint_info(peer.endpoint.addr());
            }
            let builder = iroh::Endpoint::builder(presets::Minimal).address_lookup(book);
            let endpoint = builder.bind().await.expect("bind a local endpoint");
            let mut membership = MembershipConfig::default();
            membership.active_view_capacity = view;
            let configured = Gossip::builder().membership_config(membership);
            let gossip = configured.spawn(endpoint.clone());
            let (dialed, dials) = mpsc::unbounded_channel();
            let watched = Watched {
                gossip: gossip.clone(),
                dials: dialed,
            };
            let accepting = Router::builder(endpoint.clone()).accept(ALPN, watched);
            let router = accepting.spawn();
            let topic = gossip
                .subscribe(tick_topic(), bootstrap)
                .await
                .expect("join the topic");
            let (sender, events) = topic.split();
            Self {
                endpoint,
                gossip,
                dials,
                _router: router,
                _sender: sender,
                events,
            }
        }

        fn id(&self) -> EndpointId {
            self.endpoint.id()
        }

        /// Wait for the link to `neighbor`.
        async fn linked(&mut self, neighbor: EndpointId) {
            let up = async {
                while let Some(event) = self.events.next().await {
                    if event.expect("an event") == Event::NeighborUp(neighbor) {
                        return true;
                    }
                }
                false
            };
            let linked = time::timeout(SECOND * 10, up).await;
            assert_eq!(linked, Ok(true), "no link to the neighbor within 10 s");
        }

        /// Wait for the connection of `from`, then until this member has received a control
        /// message and sent one since: the request of `from` and the answer to it. The counters
        /// are of the whole member, not of 1 peer. They are enough here: they are read when the
        /// connection is accepted, before gossip has it, and the only other traffic is with the 1
        /// neighbor (shuffles, and a retry of its join). Should that end the wait early, the 3 s of
        /// [`Self::changes`] that follow still cover the request.
        async fn answered(&mut self, from: EndpointId) {
            let counters = Arc::clone(self.gossip.metrics());
            let dials = &mut self.dials;
            let exchange = async {
                while let Some(dial) = dials.recv().await {
                    if dial.from != from {
                        continue;
                    }
                    while counters.msgs_ctrl_recv.get() <= dial.received
                        || counters.msgs_ctrl_sent.get() <= dial.sent
                    {
                        time::sleep(Duration::from_millis(10)).await;
                    }
                    return true;
                }
                false
            };
            let answered = time::timeout(SECOND * 10, exchange).await;
            assert_eq!(answered, Ok(true), "the request got no answer within 10 s");
        }

        /// The changes of the neighbors in the next 3 s.
        async fn changes(&mut self) -> Vec<Event> {
            let mut seen = Vec::new();
            let window = async {
                while let Some(event) = self.events.next().await {
                    let event = event.expect("an event");
                    if matches!(event, Event::NeighborUp(_) | Event::NeighborDown(_)) {
                        seen.push(event);
                    }
                }
            };
            let _elapsed = time::timeout(SECOND * 3, window).await;
            seen
        }
    }

    /// A node that may use the relay, 1 link of `MAX_CONNECTIONS`, and a member it is not linked to
    /// whose view holds 1 neighbor and has it already.
    struct Short {
        node: Node,
        state: EventLoopState,
        full: Peer,
        others: [Peer; 2],
    }

    impl Short {
        async fn spawn() -> Self {
            let mut full = Peer::spawn(1, Vec::new(), None).await;
            let third = Peer::spawn(5, vec![full.id()], Some(&full)).await;
            full.linked(third.id()).await;
            // The node is short and not alone: it has 1 real neighbor.
            let mut neighbor = Peer::spawn(5, Vec::new(), None).await;
            let node = Node::spawn().await;
            let mut state = fresh_state();
            state.address_book = lookup::address_book(&node.endpoint);
            lookup::add_peer_addr(&state.address_book, neighbor.endpoint.addr());
            node.sender
                .join_peers(vec![neighbor.id()])
                .await
                .expect("join the neighbor");
            neighbor.linked(node.endpoint.id()).await;
            state.linked_endpoints.insert(neighbor.id());
            state.relay_transport = PayloadPath::RelayAllowed;
            state.names.insert(test_key("full"), nick("full"));
            state.bind_peer_endpoint(test_key("full"), nick("full"), full.endpoint.addr());
            Self {
                node,
                state,
                full,
                others: [third, neighbor],
            }
        }

        async fn close(self) {
            let [third, neighbor] = self.others;
            for endpoint in [
                self.node.endpoint,
                self.full.endpoint,
                third.endpoint,
                neighbor.endpoint,
            ] {
                endpoint.close().await;
            }
        }
    }

    /// The alive tick is the only paced graft of a node that may use the relay, so it is what sends
    /// the `Join` of a starved node. A `Join` is not refused: the full member takes the node.
    #[test]
    fn the_alive_tick_of_a_starved_node_sends_its_join_while_the_relay_may_carry_payload() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut short = Box::pin(Short::spawn()).await;
            let context = short.node.context();
            short.state.below_target_since = Instant::now().checked_sub(STARVED + SECOND);

            grafts::retry_direct(&mut short.state, &context, false).await;

            assert!(
                short.state.join_ask != JoinAsk::Never,
                "the tick of a starved node sent no Join"
            );
            short.full.linked(short.node.endpoint.id()).await;
            Box::pin(short.close()).await;
        });
    }

    /// A node that is not starved asks with a low priority request, which a full member refuses:
    /// no `Join` goes out and the member keeps its neighbors.
    #[test]
    fn the_alive_tick_at_a_full_member_sends_no_join_and_evicts_nobody() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut short = Box::pin(Short::spawn()).await;
            let context = short.node.context();

            grafts::retry_direct(&mut short.state, &context, false).await;

            assert_eq!(
                short.state.graft_backoff.len(),
                1,
                "the tick sent no request, so the test shows nothing"
            );
            short.full.answered(short.node.endpoint.id()).await;
            assert_eq!(
                short.full.changes().await,
                Vec::new(),
                "the full member changed"
            );
            assert!(short.state.join_ask == JoinAsk::Never, "a Join went out");
            Box::pin(short.close()).await;
        });
    }

    /// The fill tick grafts a peer whose path is already known, and that is no new proof of the
    /// path. A node 1 peer short whose only candidate refused it lately, and whose fallback is
    /// due, asks that candidate with a `Join`: the graft must not drop the refusal, as a new
    /// proof of the path does. The `Join` stamps the fallback.
    #[test]
    fn the_fill_tick_keeps_the_refusal_of_a_peer_whose_path_it_did_not_prove_again() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The `Join` dials a peer that does not exist. The close of the node ends that dial.
            let node = Node::spawn().await;
            let context = node.context();
            let now = Instant::now();
            let candidate = endpoint_id(2);
            let mut state = state_with_a_member_to_fill(3);
            state.direct.insert(candidate, DirectState::Direct);
            // The node is starved since over STARVED, and the candidate refused it 5 s ago.
            state.below_target_since = now.checked_sub(STARVED + SECOND);
            state.graft_backoff.asked(
                candidate,
                now.checked_sub(GRAFT_REFUSED_AFTER * 2).unwrap_or(now),
            );
            state.settle_graft_backoff(now.checked_sub(SECOND * 5).unwrap_or(now));
            assert!(state.starved_join_ready(now), "the fallback is due");
            let socket = SocketAddr::from(([192, 0, 2, 7], 4000));
            let address = iroh::EndpointAddr::new(candidate).with_ip_addr(socket);

            graft_one(&mut state, &context, address.id, now).await;

            let fell_back = state.join_ask != JoinAsk::Never;
            node.endpoint.close().await;
            assert!(
                fell_back,
                "the graft of a known path dropped the refusal, so the fallback asked a Neighbor"
            );
        });
    }

    /// When the relay carries the payload, no probe writes a verdict again. So an outage leaves the
    /// starved `Join` the member that read `Direct` before it.
    #[test]
    fn an_outage_leaves_the_starved_join_its_members_on_the_relay() {
        let _guard = ::habilis_network_test_tracing::init();
        let member = endpoint_id(2);
        let mut state = state_with_a_member_to_fill(3);
        state.relay_transport = PayloadPath::RelayAllowed;
        state.direct.insert(member, DirectState::Direct);

        state.note_outage();

        let asked = join_pick(&state, rendezvous(), Instant::now(), 0);
        assert_eq!(
            asked.map(|address| address.id),
            Some(member),
            "the outage took the candidate of the `Join`"
        );
    }

    /// What one run of [`join_delay`] saw.
    struct JoinRun {
        /// From the first `Neighbor` request to the first `Join`, if a `Join` went out.
        delay: Option<Duration>,
        /// The `Join` requests in the 60 s of the run.
        joins: usize,
        /// The members that the reclaim tick and the heal tick picked.
        picks: usize,
        /// Whether each `Join` went to a member that reads `Direct`.
        joins_to_direct: bool,
        /// The member of the first `Join`.
        join_target: Option<EndpointId>,
        /// The `Neighbor` requests to that member after the `Join`.
        asks_after_join: usize,
    }

    /// The `Join` of a node that lost every link goes out within one reclaim tick of the end of the
    /// wait that reads its first request as refused, whatever the phase of the reclaim tick (400 ms)
    /// and of the heal tick (15 s), and whichever member the tick picks. The next `Join` waits for
    /// `STARVED` (`join_ask`, read by `starved_join_ready`), so the reclaim ticks that go
    /// on for 40 s after the `Join` send none.
    ///
    /// The run of 2026-11-24 asked first at 27:48.94 and asked with the `Join` at 28:16.34, 27.4 s
    /// later, because only the heal tick read the refusals: a delay from 20 s to 35 s, by the phase
    /// of the heal tick. The guard of a silent partition fails the test at 25 s. In that run 2 of
    /// the 3 members were cut, so the table has 0, 1, 2 and 3 members that read `RelayOnly`, and
    /// the pick of the member goes through the check that production makes (a `Direct` member is
    /// asked, any other is probed and not asked). The clock is a parameter, so the 152 phases of
    /// each case need no sleep.
    #[test]
    fn the_join_of_a_node_with_no_link_goes_out_one_reclaim_tick_after_the_refusal_is_due() {
        let _guard = ::habilis_network_test_tracing::init();
        let tick = Duration::from_millis(RECLAIM_MILLIS);
        let heal_phases: Vec<u64> = (0..38).map(|step| step * RECLAIM_MILLIS).collect();
        for relay_only in 0..=3_usize {
            let mut shortest = Duration::MAX;
            let mut longest = Duration::ZERO;
            let mut most_picks = 0;
            let mut most_joins = 0;
            let mut most_asks_after_join = 0;
            let mut targets: Vec<EndpointId> = Vec::new();
            for pick in 0..3 {
                for reclaim_phase in [0, 100, 200, 300] {
                    for &heal_phase in &heal_phases {
                        let run = join_delay(
                            PayloadPath::DirectOnly,
                            reclaim_phase,
                            heal_phase,
                            relay_only,
                            pick,
                        );
                        let case = format!(
                            "{relay_only} relay-only, pick {pick}, reclaim phase {reclaim_phase} ms, heal phase {heal_phase} ms"
                        );
                        assert!(
                            run.joins_to_direct,
                            "a Join goes to a Direct member ({case})"
                        );
                        shortest = shortest.min(run.delay.unwrap_or(Duration::MAX));
                        longest = longest.max(run.delay.unwrap_or(Duration::ZERO));
                        most_picks = most_picks.max(run.picks);
                        most_joins = most_joins.max(run.joins);
                        most_asks_after_join = most_asks_after_join.max(run.asks_after_join);
                        if let Some(target) = run.join_target
                            && !targets.contains(&target)
                        {
                            targets.push(target);
                        }
                    }
                }
            }
            eprintln!(
                "Join delay with {relay_only} relay-only of 3: min {shortest:?}, max {longest:?}, most picks in 60 s {most_picks}, most Joins {most_joins}, most Neighbor asks to the Join target after it {most_asks_after_join}, members that got a Join {}",
                targets.len()
            );
            assert_eq!(
                most_asks_after_join, 0,
                "the member that got the Join is not asked again with a Neighbor request ({relay_only} relay-only)"
            );
            assert_eq!(
                targets.len(),
                3 - relay_only,
                "over the pick values, each member that reads Direct gets a Join ({relay_only} relay-only)"
            );
            if relay_only == 3 {
                assert_eq!(most_joins, 0, "no member reads Direct, so no Join goes out");
            } else {
                assert_eq!(
                    most_joins, 1,
                    "one Join in 60 s, and no repeat ({relay_only} relay-only)"
                );
                assert!(
                    shortest >= GRAFT_REFUSED_AFTER,
                    "the Join waits for the read of the refusal ({relay_only} relay-only): min {shortest:?}, max {longest:?}"
                );
                assert!(
                    longest <= GRAFT_REFUSED_AFTER + tick,
                    "the Join goes out within one reclaim tick of the refusal, and one more for each member that is not asked ({relay_only} relay-only): min {shortest:?}, max {longest:?}"
                );
            }
        }
    }

    /// When the relay carries the payload, a member that no probe reached can take the `Join` too. The `Join`
    /// goes out one reclaim tick after the refusal is due, however many of the 3 members read `RelayOnly`.
    #[test]
    fn the_join_of_a_node_on_the_relay_needs_no_direct_proof() {
        let _guard = ::habilis_network_test_tracing::init();
        let tick = Duration::from_millis(RECLAIM_MILLIS);
        for relay_only in 0..=3_usize {
            let mut longest = Duration::ZERO;
            for pick in 0..3 {
                for heal_phase in (0..38).map(|step| step * RECLAIM_MILLIS) {
                    let run =
                        join_delay(PayloadPath::RelayAllowed, 0, heal_phase, relay_only, pick);
                    longest = longest.max(run.delay.unwrap_or(Duration::MAX));
                }
            }
            eprintln!("Join delay on the relay with {relay_only} relay-only of 3: max {longest:?}");
            assert!(
                longest <= GRAFT_REFUSED_AFTER + tick,
                "the Join waits for the heal tick ({relay_only} relay-only): max {longest:?}"
            );
        }
    }

    /// One run of 60 s of a node with 3 known members and no link, of which the last `relay_only`
    /// read `RelayOnly` and the others `Direct`. The reclaim tick picks with `pick`, and the
    /// reclaim tick and the heal tick run at the given phases, as the event loop runs them.
    fn join_delay(
        relay: PayloadPath,
        reclaim_phase: u64,
        heal_phase: u64,
        relay_only: usize,
        pick: usize,
    ) -> JoinRun {
        const WINDOW: u64 = 60_000;
        let start = Instant::now();
        let mut state = fresh_state();
        state.relay_transport = relay;
        let members = [(0, "one", 2), (1, "two", 3), (2, "three", 4)];
        for (index, name, seed) in members {
            state.names.insert(test_key(name), nick(name));
            state.bind_peer_endpoint(
                test_key(name),
                nick(name),
                iroh::EndpointAddr::new(endpoint_id(seed)),
            );
            let verdict = if index + relay_only >= 3 {
                DirectState::RelayOnly
            } else {
                DirectState::Direct
            };
            state.direct.insert(endpoint_id(seed), verdict);
        }
        state.note_link_count(MAX_CONNECTIONS, start);
        state.start_zero_links_gap_at(start);
        state.arm_reclaim(start);
        let mut first_ask: Option<Instant> = None;
        let mut joins: Vec<Instant> = Vec::new();
        let mut picks = 0;
        let mut joins_to_direct = true;
        let mut join_target: Option<EndpointId> = None;
        let mut asks_after_join = 0;
        // What `graft_one` does with a member: it starts the relink cooldown, and asks only a
        // member that reads `Direct`, or any member when the relay carries the payload (`ensure_direct`).
        let mut graft = |node: &mut EventLoopState, peer: EndpointId, now: Instant| {
            node.note_relink(peer, now);
            picks += 1;
            if !relay.relay_allowed() && node.direct.get(&peer) != Some(&DirectState::Direct) {
                return;
            }
            let target = GraftTarget {
                peer,
                rendezvous: rendezvous(),
            };
            match graft_request(node, target, MAX_CONNECTIONS, now, true) {
                GraftRequest::Neighbor => {
                    first_ask.get_or_insert(now);
                    if join_target == Some(peer) {
                        asks_after_join += 1;
                    }
                }
                GraftRequest::Join => {
                    joins.push(now);
                    join_target.get_or_insert(peer);
                    joins_to_direct &= node.direct.get(&peer) == Some(&DirectState::Direct);
                }
                GraftRequest::Skip => {}
            }
        };
        for millis in (0..WINDOW).step_by(100) {
            let now = start + Duration::from_millis(millis);
            if millis >= reclaim_phase
                && (millis - reclaim_phase).is_multiple_of(RECLAIM_MILLIS)
                && let Some(address) =
                    isolated_tick(&mut state, MAX_CONNECTIONS, rendezvous(), now, pick)
            {
                graft(&mut state, address.id, now);
            }
            if millis >= heal_phase && (millis - heal_phase).is_multiple_of(15_000) {
                state.note_link_count(MAX_CONNECTIONS, now);
                state.settle_graft_backoff(now);
                // The two branches of `retry_direct`.
                let asked = if relay.relay_allowed() {
                    next_fill(&state, MAX_CONNECTIONS, rendezvous(), now, pick)
                } else {
                    retry_candidates_at(&state, rendezvous(), MAX_CONNECTIONS, false, now)
                        .into_iter()
                        .next()
                };
                if let Some(address) = asked {
                    graft(&mut state, address.id, now);
                }
            }
        }
        let delay: Option<Duration> = first_ask
            .zip(joins.first())
            .map(|(asked, joined)| joined.duration_since(asked));
        JoinRun {
            delay,
            joins: joins.len(),
            picks,
            joins_to_direct,
            join_target,
            asks_after_join,
        }
    }
}
