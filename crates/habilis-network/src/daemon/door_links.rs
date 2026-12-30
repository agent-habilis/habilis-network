//! What the doors make the event loop hold: a joiner holds its claim back after an answer, and a
//! holder links to the joiner of a knock.

use std::collections::HashMap;
use std::mem;

use iroh::{EndpointAddr, EndpointId, TransportAddr};

use crate::daemon::handler_ctx::HandlerCtx;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::daemon::state::TestHold;
use crate::daemon::state::{DirectState, EventLoopState};
use crate::transport::webrtc::offer::Origin;
use crate::transport::{ANSWER_HOLDS, RoundEpoch, probe, webrtc};
use crate::util::bounded_fifo_set::BoundedFifoSet;
use crate::util::clock::Instant;
use crate::util::tuning::{
    DOOR_CLAIM_HOLD, DOOR_COOLDOWN_SLOTS, DOOR_JOIN_INTERVAL, DOOR_LINK_DEADLINE,
    LANE_OFFERS_IN_FLIGHT,
};
use crate::{beacon, lookup};

use super::cohost_arm;

/// What the knocks of a joiner made, which is what its deadline takes back.
#[derive(Debug, Clone, Copy, Default)]
struct Made {
    /// The node knew nothing of the joiner before the knock: all that it holds of it goes.
    fresh: bool,
    /// The `WebRTC` round that a knock started.
    round: Option<RoundEpoch>,
}

/// What a knock waits for.
#[derive(Debug)]
struct Waiting {
    deadline: Instant,
    /// The link is a `Join` past the ceiling, and the graft has not taken it.
    join: bool,
    made: Made,
}

/// The state of both sides of the doors.
#[derive(Debug)]
pub(crate) struct DoorLinks {
    hold_until: Option<Instant>,
    /// The holders that held our claim back once. None of them does again.
    held_for: BoundedFifoSet<EndpointId>,
    /// The joiners whose address a knock that dialled them put in the book. Ids are free, so the
    /// oldest one goes.
    booked: BoundedFifoSet<EndpointId>,
    /// The joiners that a knock dials and that have no link yet.
    waiting: HashMap<EndpointId, Waiting>,
    last_join: Option<Instant>,
    /// What the last answer of a door said of its holder, and when.
    last_room: Option<(beacon::HolderRoom, Instant)>,
}

impl Default for DoorLinks {
    fn default() -> Self {
        Self {
            hold_until: None,
            held_for: BoundedFifoSet::new(DOOR_COOLDOWN_SLOTS),
            booked: BoundedFifoSet::new(DOOR_COOLDOWN_SLOTS),
            waiting: HashMap::new(),
            last_join: None,
            last_room: None,
        }
    }
}

impl DoorLinks {
    /// Whether an answer of a door holds our claim back at `now`.
    pub(crate) fn holds_claim(&self, now: Instant) -> bool {
        self.hold_until.is_some_and(|until| now < until)
    }

    /// A door answered at `now` that its holder has `room`.
    pub(crate) fn note_room(&mut self, room: beacon::HolderRoom, now: Instant) {
        self.last_room = Some((room, now));
    }

    /// The room of the holder, as the last answer of a door said it. An answer older than
    /// [`ANSWER_HOLDS`] at `now` says nothing, and reads as free.
    pub(crate) fn holder_room(&self, now: Instant) -> beacon::HolderRoom {
        self.last_room
            .filter(|(_, at)| now.saturating_duration_since(*at) < ANSWER_HOLDS)
            .map_or_else(beacon::HolderRoom::default, |(room, _)| room)
    }

    /// A door named `holder`, which is not in our mesh. Returns whether that starts a hold: once
    /// for each holder, and never while one runs, so that the claim waits no longer than
    /// [`DOOR_CLAIM_HOLD`] for any number of holders.
    fn hold_claim_for(&mut self, holder: EndpointId, now: Instant) -> bool {
        if !self.held_for.insert(holder) || self.holds_claim(now) {
            return false;
        }
        self.hold_until = Some(now + DOOR_CLAIM_HOLD);
        true
    }

    /// A link to a member is up: a hold has done its work, and if the holder leaves now, we take
    /// over as any member does.
    pub(crate) fn end_hold(&mut self) {
        self.hold_until = None;
    }

    /// Whether a hold ran out at `now` with no link to end it. True once for each hold.
    fn hold_ran_out(&mut self, now: Instant) -> bool {
        let ran_out = self.hold_until.is_some_and(|until| now >= until);
        if ran_out {
            self.hold_until = None;
        }
        ran_out
    }

    fn join_allowed(&self, now: Instant) -> bool {
        self.last_join
            .is_none_or(|at| now.saturating_duration_since(at) >= DOOR_JOIN_INTERVAL)
    }

    /// A knock dials `peer` from `now`.
    fn wait_for(&mut self, peer: EndpointId, now: Instant, join: bool, made: Made) {
        let deadline = now + DOOR_LINK_DEADLINE;
        // What an earlier knock of it made is still the knock's.
        let earlier = self
            .waiting
            .get(&peer)
            .map_or_else(Made::default, |waiting| waiting.made);
        let made = Made {
            fresh: made.fresh || earlier.fresh,
            round: made.round.or(earlier.round),
        };
        let waiting = Waiting {
            deadline,
            join,
            made,
        };
        self.waiting.insert(peer, waiting);
    }

    /// The link to `peer` is a `Join` from `now`, and the next one waits.
    fn start_join(&mut self, peer: EndpointId, now: Instant, made: Made) {
        self.last_join = Some(now);
        self.wait_for(peer, now, true, made);
    }

    /// Whether the link to `peer` is a `Join` that still waits.
    pub(crate) fn join_waits(&self, peer: EndpointId) -> bool {
        self.waiting.get(&peer).is_some_and(|waiting| waiting.join)
    }

    /// The graft of `peer` takes its `Join`, if it has one.
    pub(crate) fn take_join(&mut self, peer: EndpointId) -> bool {
        self.waiting
            .get_mut(&peer)
            .is_some_and(|waiting| mem::take(&mut waiting.join))
    }

    /// The link to `peer` is up: nothing waits for it, and as a holder it may hold our claim
    /// again after a new loss.
    pub(crate) fn linked(&mut self, peer: EndpointId) {
        self.waiting.remove(&peer);
        self.held_for.remove(&peer);
        self.known(peer);
    }

    /// `peer` is a member: its address is no knock's to take out of the book.
    pub(crate) fn known(&mut self, peer: EndpointId) {
        self.booked.remove(&peer);
    }

    /// The joiners whose link did not come in time, out of the record, each with what its
    /// knocks made.
    fn take_late(&mut self, now: Instant) -> Vec<(EndpointId, Made)> {
        let late: Vec<(EndpointId, Made)> = self
            .waiting
            .iter()
            .filter(|(_, waiting)| now >= waiting.deadline)
            .map(|(peer, waiting)| (*peer, waiting.made))
            .collect();
        for (peer, _) in &late {
            self.waiting.remove(peer);
        }
        late
    }
}

/// Take back what a knock made that got no link in time, and end a hold that ran out.
pub(super) fn expire(state: &mut EventLoopState, now: Instant) {
    if state.door_links.hold_ran_out(now) {
        // The claim that waited goes on now, not at a heal tick.
        state.arm_reclaim(now);
    }
    for (peer, made) in state.door_links.take_late(now) {
        let Made { fresh, round } = made;
        if is_more_than_a_joiner(state, peer) {
            continue;
        }
        if let (Some(round), Some(handle)) = (round, &state.webrtc) {
            state.webrtc_admission.take_back_round(peer, round, handle);
        }
        // A round or a session that is left is the joiner's own. It is then held by more than the
        // knock: what carries its session is not closed, as after an offer of it with no knock.
        let holds_its_own: bool = state.webrtc_admission.holds_round(peer)
            || state
                .webrtc
                .as_ref()
                .is_some_and(|handle| handle.has_session(&peer));
        if fresh && holds_its_own {
            // Only the knock can have made these, and nothing else would take them away: the
            // record of a graft stays until a link comes up, and ids are free.
            state.direct.remove(&peer);
            state.graft_backoff.reset(peer);
        }
        let fresh = fresh && !holds_its_own;
        if !fresh && state.direct.get(&peer) == Some(&DirectState::Pending) {
            state.direct.remove(&peer);
            state.direct_probes.remove(&peer);
        }
        if fresh {
            // Ids are free: nothing of it may stay.
            state.door_links.booked.remove(&peer);
            state.webrtc_admission.forget_refusal(peer);
            state.forget_endpoint_state(peer);
        } else if !(holds_its_own && session_published_address(state, peer)) {
            // The entry goes as a whole. One that a session of it published stays, and keeps its
            // place of the book, which bounds it.
            forget_address(state, peer);
        }
    }
}

/// Whether `peer` is held by more than a knock of it, so that nothing of it is a knock's alone to
/// take back: it is in our mesh, a dial hint of a nickname names it, it is a member of the roster
/// (one that knocked after it lost its links, whose directed messages can ride its session with
/// us), or a later rung waits to join it.
fn is_more_than_a_joiner(state: &EventLoopState, peer: EndpointId) -> bool {
    let named = state.member_address_of(peer).is_some() || state.endpoint_is_bound(peer);
    state.holder_is_in_mesh(peer) || named || state.later_rungs.join_wanted.contains(&peer)
}

/// Whether the book holds an address of `peer` that a session with it published.
fn session_published_address(state: &EventLoopState, peer: EndpointId) -> bool {
    state
        .address_book
        .get_endpoint_info(peer)
        .is_some_and(|info| {
            info.into_endpoint_addr()
                .addrs
                .iter()
                .any(TransportAddr::is_custom)
        })
}

/// Take the address of `joiner` out of the book, if a knock put it there.
fn forget_address(state: &mut EventLoopState, joiner: EndpointId) {
    if state.door_links.booked.remove(&joiner) {
        state.address_book.remove_endpoint_info(joiner);
    }
}

/// Whether a `WebRTC` round for a knock of `joiner` stays within the limits of the member lanes. A
/// knock never evicts a connection.
fn lane_has_room(state: &EventLoopState, joiner: EndpointId) -> bool {
    let admission = &state.webrtc_admission;
    admission.in_flight() < LANE_OFFERS_IN_FLIGHT && admission.session_fits_without_eviction(joiner)
}

/// A door named `holder` to us, a joiner. Returns whether our claim is now held back for it.
pub(super) fn note_door_answer(
    state: &mut EventLoopState,
    node: EndpointId,
    holds_beacon: bool,
    holder: EndpointId,
) -> bool {
    if holds_beacon || holder == node || state.has_member_link() || state.holder_is_in_mesh(holder)
    {
        return false;
    }
    let held = state.door_links.hold_claim_for(holder, Instant::now());
    if held {
        state.end_claim_for_a_holder();
        tracing::info!(
            target: "habilis_network::beacon",
            node = %node.fmt_short(),
            holder = %holder.fmt_short(),
            "a door names a holder outside our mesh: the claim waits"
        );
    }
    held
}

/// A door answered our knock, or gave up. Returns whether our claim is now held back.
pub(super) fn take_door_answer(
    state: &mut EventLoopState,
    node: EndpointId,
    holds_beacon: bool,
    answer: Option<beacon::DoorAnswer>,
) -> bool {
    state.idle.ext.other += 1;
    let Some(beacon::DoorAnswer { holder, room }) = answer else {
        return false;
    };
    state.door_links.note_room(room, Instant::now());
    note_door_answer(state, node, holds_beacon, holder)
}

/// Whether this node, as a holder, has a free connection: what its doors answer, and what bounds
/// the `Join`s of the knocks.
pub(super) fn holder_room(state: &EventLoopState, max_connections: usize) -> beacon::HolderRoom {
    if state.linked_endpoints.len() < max_connections {
        beacon::HolderRoom::Free
    } else {
        beacon::HolderRoom::Full
    }
}

/// Link to the joiner of `knock`, or drop the knock. Only a knock that starts a dial takes from the
/// limits.
pub(super) async fn answer_knock(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    params: &beacon::RendezvousParams,
    holds_beacon: bool,
    knock: beacon::Knock,
) {
    state.idle.ext.other += 1;
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    if state.test_holds.contains(&TestHold::DropKnocks) {
        return;
    }
    let joiner = knock.joiner;
    let now = Instant::now();
    let at_ceiling = holder_room(state, context.max_connections) == beacon::HolderRoom::Full;
    if !holds_beacon
        || joiner == context.endpoint.id()
        || state.holder_is_in_mesh(joiner)
        || (at_ceiling && !state.door_links.join_allowed(now))
        // Asked again here: an earlier knock of the queue may have taken it.
        || !params.doors.may_pass(joiner)
    {
        return;
    }
    // An attached session is ready for its graft, and a relay that carries payload needs no dial.
    let attached = state
        .webrtc
        .as_ref()
        .is_some_and(|handle| handle.has_session(&joiner));
    if state.direct.get(&joiner) == Some(&DirectState::Pending)
        && !attached
        && !state.relay_transport.relay_allowed()
    {
        // A dial of it runs: the knock adds none, and leaves its deadline as it is.
        if state.proof_is_awaited(joiner) {
            return;
        }
        // With neither, the mark waits for nothing: the joiner is as a new one.
        state.direct.remove(&joiner);
    }
    tracing::info!(
        target: "habilis_network::beacon",
        node = %context.endpoint.id().fmt_short(),
        joiner = %joiner.fmt_short(),
        lane = ?knock.lane,
        relay = %knock.relay,
        at_ceiling,
        "a joiner knocked on a door: linking to it"
    );
    let fresh = !state.direct.contains_key(&joiner)
        && state.address_book.get_endpoint_info(joiner).is_none();
    // Every relay of the list of the mesh: the home of the joiner can be another than the one of
    // the door that it knocked on.
    let relays = lookup::relay_list(&params.lookups.relay_lookup);
    let relayed = relays.fold(EndpointAddr::new(joiner), EndpointAddr::with_relay_url);
    let adds_address = state.address_book.get_endpoint_info(joiner).is_none();
    lookup::add_peer_addr(&state.address_book, relayed.clone());
    // An address with relays only reads as a browser, so a joiner that asks for no lane is one of
    // unknown transports, as a holder on a later rung is.
    let known = match knock.lane {
        beacon::Lane::WebRtc => relayed,
        beacon::Lane::AsItIs => cohost_arm::address_to_try(state, joiner, relayed),
    };
    let needs_lane = webrtc::lane_needs::needs_webrtc_lane(&known)
        || webrtc::lane_needs::local_needs_webrtc_lane(state.local_udp_transport);
    // The limits of the lanes bound a new round, not a link that the relay or a session carries.
    let lane = state.webrtc.as_ref();
    let no_session = lane.is_some_and(|handle| !handle.has_session(&joiner));
    let starts_a_round = needs_lane
        && no_session
        && !state.relay_transport.relay_allowed()
        && !state.webrtc_admission.holds_round(joiner);
    let was_marked = state.direct.contains_key(&joiner);
    // A refusal of an earlier link says nothing about a joiner that asks for one.
    state.graft_backoff.reset(joiner);
    let ensured = if starts_a_round && !lane_has_room(state, joiner) {
        probe::Ensured::Nothing
    } else {
        probe::ensure_direct_from(state, context, joiner, &known, Origin::Door)
    };
    if ensured == probe::Ensured::Nothing {
        // A knock with no dial costs nothing.
        if !was_marked {
            state.direct.remove(&joiner);
        }
        if adds_address {
            state.address_book.remove_endpoint_info(joiner);
        }
        forget_address(state, joiner);
        return;
    }
    // Only a knock that dials takes a place of the book, so no other one evicts a joiner.
    if adds_address
        && let Some(oldest) = state.door_links.booked.insert_evicting(joiner)
        && !is_more_than_a_joiner(state, oldest)
    {
        state.address_book.remove_endpoint_info(oldest);
    }
    params.doors.take(joiner);
    state.keep_from_teardown(joiner);
    let round = match ensured {
        probe::Ensured::Dialing(round) => round,
        probe::Ensured::Graft | probe::Ensured::Nothing => None,
    };
    let made = Made { fresh, round };
    if at_ceiling {
        state.door_links.start_join(joiner, now, made);
    } else {
        state.door_links.wait_for(joiner, now, false, made);
    }
    if ensured == probe::Ensured::Graft {
        probe::graft_proven(state, context, joiner).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::net::SocketAddr;
    use std::sync::{Arc, Weak};
    use std::time::Duration;

    use iroh::{Endpoint, EndpointAddr, EndpointId, RelayUrl, SecretKey};
    use iroh_gossip::{Gossip, TopicId};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time;

    use super::{
        DoorLinks, Made, answer_knock, expire, holder_room, note_door_answer, take_door_answer,
    };
    use crate::daemon::config::CoHostPolicy;
    use crate::daemon::handler_ctx::HandlerCtx;
    use crate::daemon::state::{DirectState, EventLoopState, RendezvousFlag};
    use crate::daemon::{cohost_arm, event_loop};
    use crate::gossip::event::SilentSink;
    use crate::gossip::heal;
    use crate::protocol::identity::Identity;
    use crate::protocol::meshes::{LookupOpts, RelayChoice};
    use crate::protocol::{MeshId, Nickname};
    use crate::testing::{self, endpoint_id};
    use crate::transport::webrtc::offer::Origin;
    use crate::transport::webrtc::signal_peer::{SignalPeer, node as endpoint_with_webrtc};
    use crate::transport::webrtc::{retry, web_rtc_signal_acceptor};
    use crate::transport::{
        ANSWER_HOLDS, BeaconBegun, MeshSender, PayloadPath, SignalAdmission, UdpTransport,
        UnicastPool, probe,
    };
    use crate::util::clock::{Instant, SystemTime};
    use crate::util::tuning::{
        ALIVE_INTERVAL, DOOR_CLAIM_HOLD, DOOR_COOLDOWN_SLOTS, DOOR_JOIN_INTERVAL,
        DOOR_LINK_DEADLINE, LANE_OFFERS_IN_FLIGHT,
    };
    use crate::{beacon, lifecycle, lookup};
    use habilis_network_iroh_webrtc_transport::WebRtcHandle;

    #[test]
    fn a_holder_holds_the_claim_back_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();

        assert!(
            links.hold_claim_for(endpoint_id(2), start),
            "the first answer"
        );
        assert!(links.holds_claim(start), "it holds");
        let after = start + DOOR_CLAIM_HOLD;
        assert!(!links.holds_claim(after), "the hold ends");
        assert!(
            !links.hold_claim_for(endpoint_id(2), after),
            "the same holder did not link: it holds nothing again"
        );
        assert!(!links.holds_claim(after), "no new hold");
        assert!(
            links.hold_claim_for(endpoint_id(3), after),
            "another one does"
        );
    }

    #[test]
    fn a_full_holder_is_said_until_a_newer_answer_or_the_end_of_its_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();
        let full = |of: &DoorLinks, at| of.holder_room(at) == beacon::HolderRoom::Full;
        assert!(!full(&links, start), "no answer");

        links.note_room(beacon::HolderRoom::Full, start);
        let late = start + ANSWER_HOLDS.saturating_sub(Duration::from_millis(1));
        assert!(full(&links, late), "it holds");
        assert!(!full(&links, start + ANSWER_HOLDS), "it ran out");

        links.note_room(beacon::HolderRoom::Free, start);
        assert!(!full(&links, start), "a free place ends it");
    }

    #[test]
    fn a_holder_is_full_at_its_ceiling_and_free_again_below_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        state.link(endpoint_id(1));
        assert_eq!(holder_room(&state, 2), beacon::HolderRoom::Free, "1 of 2");
        state.link(endpoint_id(2));
        assert_eq!(holder_room(&state, 2), beacon::HolderRoom::Full, "2 of 2");
        state.unlink(endpoint_id(1));
        assert_eq!(holder_room(&state, 2), beacon::HolderRoom::Free, "1 left");
    }

    #[test]
    fn a_holder_at_its_ceiling_starts_1_join_in_each_interval() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();

        assert!(links.join_allowed(start), "the first");
        links.start_join(endpoint_id(2), start, Made::default());
        let early = start + DOOR_JOIN_INTERVAL.saturating_sub(Duration::from_millis(1));
        assert!(!links.join_allowed(early), "inside the interval");
        assert!(links.join_allowed(start + DOOR_JOIN_INTERVAL), "after it");
        assert!(links.join_waits(endpoint_id(2)), "the Join waits");
        assert!(links.take_join(endpoint_id(2)), "the graft takes it");
        assert!(!links.take_join(endpoint_id(2)), "once");
    }

    #[test]
    fn a_later_knock_keeps_what_an_earlier_one_made() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();
        let admission = SignalAdmission::new(8);
        let handle = lookup::build_webrtc_handle(endpoint_id(9));
        let guard = admission
            .try_admit(endpoint_id(2), &handle)
            .expect("a round");
        let made = Made {
            fresh: true,
            round: Some(guard.epoch()),
        };
        links.wait_for(endpoint_id(2), start, false, made);

        links.wait_for(endpoint_id(2), start, false, Made::default());

        let late = links.take_late(start + DOOR_LINK_DEADLINE);
        let kept = late.first().map(|(_, taken)| (taken.fresh, taken.round));
        assert_eq!(
            kept,
            Some((true, Some(guard.epoch()))),
            "the later knock forgot what the earlier one made"
        );
    }

    #[test]
    fn the_first_link_to_a_member_ends_the_hold() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        state.rendezvous_id = Some(endpoint_id(1));
        let us = endpoint_id(9);
        assert!(
            note_door_answer(&mut state, us, false, endpoint_id(2)),
            "the answer holds the claim"
        );

        state.link(endpoint_id(1));
        assert!(
            state.door_links.holds_claim(Instant::now()),
            "a link to the rendezvous is no link to a member"
        );
        state.link(endpoint_id(3));

        assert!(
            !state.door_links.holds_claim(Instant::now()),
            "the hold goes on after the first link to a member"
        );
        assert!(
            !note_door_answer(&mut state, us, false, endpoint_id(4)),
            "an answer that comes after the link holds nothing"
        );
    }

    /// Ids are free, so what a knock puts in the address book has a bound.
    #[test]
    fn knocks_that_lead_to_no_link_do_not_grow_the_address_book() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let endpoint = lookup::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                lookup::TransportHandles::default(),
            )
            .await
            .expect("loopback endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let topic = TopicId::from_bytes([7u8; 32]);
            let (sender, _receiver) = gossip
                .subscribe(topic, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let sender = MeshSender::new(sender);
            let relay: RelayUrl = "https://relay.example/".parse().expect("a literal URL");
            let secret = SecretKey::generate();
            let mut params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: topic,
                id: secret.public(),
                secret,
                bind_ports: Vec::new(),
                lookups: LookupOpts::new(RelayChoice::Custom(vec![relay.clone().into()])),
                bind_options: lookup::TransportOpts::default(),
                relay_transport: PayloadPath::RelayAllowed,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
            };
            let mesh = MeshId::from("test");
            let author = testing::nick("holder");
            let identity = Identity::generate();
            let sink = SilentSink;
            let context = HandlerCtx {
                sender: &sender,
                endpoint: &endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey: identity.author_key(),
                max_connections: 1024,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &sink,
            };
            let mut state: EventLoopState = testing::fresh_state();
            let joiners: Vec<_> = (0..3 * DOOR_COOLDOWN_SLOTS)
                .map(|_| SecretKey::generate().public())
                .collect();

            for joiner in &joiners {
                let knock = beacon::Knock {
                    joiner: *joiner,
                    lane: beacon::Lane::AsItIs,
                    relay: relay.clone(),
                };
                // A budget of its own for each: the bound of the book is what is under test.
                params.doors = beacon::DoorPlan::none();
                answer_knock(&mut state, &context, &params, true, knock).await;
            }

            let in_book =
                |joiner: &EndpointId| state.address_book.get_endpoint_info(*joiner).is_some();
            let held = joiners.iter().filter(|joiner| in_book(joiner)).count();
            assert!(
                held <= DOOR_COOLDOWN_SLOTS,
                "the book holds {held} of {} joiners",
                joiners.len()
            );
            assert!(
                in_book(&joiners[joiners.len() - 1]),
                "the joiner that just knocked can be dialled"
            );
            endpoint.close().await;
        });
    }

    /// A full book of joiners that earlier knocks dialled, oldest first.
    fn full_book(state: &mut EventLoopState) -> Vec<EndpointId> {
        (0..DOOR_COOLDOWN_SLOTS)
            .map(|_| {
                let joiner = SecretKey::generate().public();
                lookup::add_peer_addr(&state.address_book, EndpointAddr::new(joiner));
                state.door_links.booked.insert(joiner);
                joiner
            })
            .collect()
    }

    /// A holder with a loopback endpoint, to give knocks to.
    struct Holder {
        endpoint: Endpoint,
        sender: MeshSender,
        params: beacon::RendezvousParams,
        mesh: MeshId,
        author: Nickname,
        identity: Identity,
        sink: SilentSink,
        relay: RelayUrl,
    }

    impl Holder {
        async fn new() -> Self {
            let endpoint = lookup::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                lookup::TransportHandles::default(),
            )
            .await
            .expect("loopback endpoint");
            Self::on(endpoint).await
        }

        /// A holder on `endpoint`.
        async fn on(endpoint: Endpoint) -> Self {
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let topic = TopicId::from_bytes([7u8; 32]);
            let (sender, _receiver) = gossip
                .subscribe(topic, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let relay: RelayUrl = "https://relay.example/".parse().expect("a literal URL");
            let secret = SecretKey::generate();
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: topic,
                id: secret.public(),
                secret,
                bind_ports: Vec::new(),
                lookups: LookupOpts::new(RelayChoice::Custom(vec![relay.clone().into()])),
                bind_options: lookup::TransportOpts::default(),
                relay_transport: PayloadPath::RelayAllowed,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
            };
            Self {
                endpoint,
                sender: MeshSender::new(sender),
                params,
                mesh: MeshId::from("test"),
                author: testing::nick("holder"),
                identity: Identity::generate(),
                sink: SilentSink,
                relay,
            }
        }

        fn context(&self, max_connections: usize) -> HandlerCtx<'_> {
            HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections,
                rendezvous_id: self.params.id,
                external_msg_tx: None,
                sink: &self.sink,
            }
        }

        /// The knock of `joiner`, given as the loop gives it, to a holder with room for
        /// `max_connections` links.
        async fn knocked(
            &self,
            state: &mut EventLoopState,
            joiner: EndpointId,
            lane: beacon::Lane,
            max_connections: usize,
        ) {
            let context = self.context(max_connections);
            let knock = beacon::Knock {
                joiner,
                lane,
                relay: self.relay.clone(),
            };
            answer_knock(state, &context, &self.params, true, knock).await;
        }
    }

    fn run(body: impl Future<Output = ()>) {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), body);
    }

    #[test]
    fn a_knock_that_makes_no_dial_takes_no_join() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            let busy = busy_rounds(&holder, &mut state);
            let joiner = SecretKey::generate().public();

            holder
                .knocked(&mut state, joiner, beacon::Lane::WebRtc, 0)
                .await;

            assert!(!state.door_links.join_waits(joiner), "a Join waits");
            assert!(
                state.door_links.join_allowed(Instant::now()),
                "the knock took the Join of the interval"
            );
            assert!(!state.direct.contains_key(&joiner), "a dial is marked");
            drop(busy);
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_knock_that_makes_no_dial_evicts_no_booked_joiner() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            let busy = busy_rounds(&holder, &mut state);
            let booked = full_book(&mut state);
            let joiner = SecretKey::generate().public();

            holder
                .knocked(&mut state, joiner, beacon::Lane::WebRtc, 8)
                .await;

            let in_book = |of| state.address_book.get_endpoint_info(of).is_some();
            assert!(in_book(booked[0]), "the oldest one lost its address");
            assert!(!in_book(joiner), "the knock left an address");
            drop(busy);
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_knock_that_dials_evicts_the_oldest_booked_joiner() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let booked = full_book(&mut state);
            let joiner = SecretKey::generate().public();

            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;

            let in_book = |of| state.address_book.get_endpoint_info(of).is_some();
            assert!(!in_book(booked[0]), "the book grew past its places");
            assert!(in_book(booked[1]), "more than the oldest went");
            assert!(in_book(joiner), "the joiner has no address");
            holder.endpoint.close().await;
        });
    }

    /// The answer to a round of the joiner put the address of its session in the book.
    #[test]
    fn the_deadline_keeps_the_address_that_a_session_of_the_joiner_published() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            let own = state.webrtc_admission.try_admit(joiner, &webrtc);
            let _own = own.expect("the round of the joiner");
            web_rtc_signal_acceptor::register_session_addr(&state.address_book, joiner);

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            let kept = state.address_book.get_endpoint_info(joiner);
            assert!(kept.is_some(), "the address of its session is gone");
            assert!(
                state.door_links.booked.contains(&joiner),
                "no place of the book bounds it"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_knock_with_no_link_in_time_is_taken_back() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 0)
                .await;
            assert!(state.door_links.join_waits(joiner), "the Join waits");

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(!state.door_links.join_waits(joiner), "the Join still waits");
            assert!(!state.direct.contains_key(&joiner), "the dial is marked");
            assert!(
                state.address_book.get_endpoint_info(joiner).is_none(),
                "the address is in the book"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_hold_that_runs_out_opens_the_claim_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let us = endpoint_id(9);
        assert!(
            note_door_answer(&mut state, us, false, endpoint_id(2)),
            "the answer holds the claim"
        );
        assert!(state.reclaim_until.is_none(), "no window yet");

        expire(&mut state, Instant::now() + DOOR_CLAIM_HOLD);

        assert!(
            state.reclaim_until.is_some(),
            "the claim waits for a heal tick"
        );
    }

    #[test]
    fn a_hold_makes_the_readings_before_it_count_for_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let us = endpoint_id(9);
        state.rendezvous_flags.insert(RendezvousFlag::ProbeReadFree);

        assert!(
            note_door_answer(&mut state, us, false, endpoint_id(2)),
            "the answer holds the claim"
        );
        assert!(
            !state
                .rendezvous_flags
                .contains(&RendezvousFlag::ProbeReadFree),
            "a free reading of before the hold counts after it"
        );

        state.rendezvous_flags.insert(RendezvousFlag::ProbeReadFree);
        assert!(
            !note_door_answer(&mut state, us, false, endpoint_id(2)),
            "the same holder holds nothing again"
        );
        assert!(
            state
                .rendezvous_flags
                .contains(&RendezvousFlag::ProbeReadFree),
            "an answer that starts no hold took a reading away"
        );
    }

    #[test]
    fn a_hold_ends_the_turn_to_claim_that_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        state
            .takeover
            .wait_for_turn(Instant::now(), SystemTime::now(), Duration::from_secs(2));

        assert!(
            note_door_answer(&mut state, endpoint_id(9), false, endpoint_id(2)),
            "the answer holds the claim"
        );

        assert_eq!(
            state.takeover.due_at(),
            None,
            "a turn of before the hold can still claim"
        );
    }

    /// A holder ends a claim that is under way when our turn waits or a probe before a claim is out.
    #[test]
    fn a_hold_ends_a_claim_only_if_one_is_under_way() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for (has_turn, is_probe_out) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let mut state = testing::fresh_state();
                if has_turn {
                    let wait = Duration::from_secs(2);
                    let (now, wall) = (Instant::now(), SystemTime::now());
                    state.takeover.wait_for_turn(now, wall, wait);
                }
                let probe = is_probe_out.then(|| beacon::RivalProbe {
                    rx: oneshot::channel().1,
                    task: tokio::spawn(async {}),
                    endpoints: Vec::new(),
                    stop: beacon::DialStop::NoDial,
                    purpose: beacon::ProbePurpose::BeforeClaim(state.takeover.epoch()),
                    closed: None,
                });
                assert!(
                    !event_loop::ends_claim_under_way(&mut state, probe.as_ref()),
                    "no holder came"
                );

                assert!(
                    note_door_answer(&mut state, endpoint_id(9), false, endpoint_id(2)),
                    "the answer holds the claim"
                );

                assert_eq!(
                    event_loop::ends_claim_under_way(&mut state, probe.as_ref()),
                    has_turn || is_probe_out,
                    "turn {has_turn}, probe {is_probe_out}"
                );
            }
        });
    }

    /// The answer of a probe that is out at the start of a hold does not count, and neither does
    /// the one of a probe that is out when the arbitration is reopened: a link to the rendezvous
    /// came or went, the relay rung changed, or the process slept. A member that is alone still
    /// claims, because the next probe counts.
    #[test]
    fn the_answer_of_a_probe_of_before_a_hold_or_a_reopen_does_not_count() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let out = state.takeover.epoch();
        assert!(state.takeover.counts(out), "nothing happened yet");
        assert!(
            note_door_answer(&mut state, endpoint_id(9), false, endpoint_id(2)),
            "the answer holds the claim"
        );
        assert!(!state.takeover.counts(out), "it started before the hold");

        let mut alone = testing::fresh_state();
        let before = alone.takeover.epoch();
        alone.forget_rendezvous_verdict();
        assert!(!alone.takeover.counts(before), "it started before");
        assert!(
            cohost_arm::may_probe_to_claim(&alone),
            "a member that is alone probes again"
        );
        let next = cohost_arm::epoch_to_probe_in(CoHostPolicy::Deferred, &alone);
        assert!(
            next.is_some_and(|epoch| alone.takeover.counts(epoch)),
            "the next probe starts in an epoch that counts"
        );
    }

    #[test]
    fn a_member_that_lost_all_its_links_is_held_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        state.rendezvous_id = Some(endpoint_id(1));
        let us = endpoint_id(9);
        state.link(endpoint_id(3));
        state.linked_endpoints.remove(&endpoint_id(3));

        assert!(
            note_door_answer(&mut state, us, false, endpoint_id(2)),
            "a member with no link holds nothing"
        );
    }

    /// A member that lost its links can knock while directed messages still ride its session.
    #[test]
    fn a_knock_of_a_member_of_the_roster_takes_nothing_back() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            state
                .peer_endpoints
                .insert(testing::nick("member"), EndpointAddr::new(joiner));
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 0)
                .await;

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(!state.door_links.join_waits(joiner), "the Join still waits");
            assert!(
                state.direct.contains_key(&joiner),
                "the dial of a member was taken back"
            );
            assert!(
                state.address_book.get_endpoint_info(joiner).is_some(),
                "the address of a member was taken back"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_holder_that_was_linked_can_hold_the_claim_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        state.rendezvous_id = Some(endpoint_id(1));
        let us = endpoint_id(9);
        assert!(
            note_door_answer(&mut state, us, false, endpoint_id(2)),
            "the first answer"
        );
        state.link(endpoint_id(2));
        state.linked_endpoints.remove(&endpoint_id(2));

        assert!(
            note_door_answer(&mut state, us, false, endpoint_id(2)),
            "after a new loss the same holder holds nothing"
        );
    }

    /// A state with `WebRTC` and as many rounds in flight as the member lanes may have.
    fn busy_rounds(holder: &Holder, state: &mut EventLoopState) -> Vec<impl Sized + use<>> {
        let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
        state.webrtc = Some(webrtc.clone());
        (0..LANE_OFFERS_IN_FLIGHT)
            .map(|_| {
                state
                    .webrtc_admission
                    .try_admit_offer(SecretKey::generate().public(), &webrtc)
                    .expect("a free round")
            })
            .collect()
    }

    #[test]
    fn a_knock_that_needs_no_round_is_not_bounded_by_the_rounds() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::RelayAllowed;
            let busy = busy_rounds(&holder, &mut state);
            let joiner = SecretKey::generate().public();

            holder
                .knocked(&mut state, joiner, beacon::Lane::WebRtc, 0)
                .await;

            assert!(
                !state.door_links.join_allowed(Instant::now()),
                "the knock of a joiner that the relay carries was dropped"
            );
            drop(busy);
            holder.endpoint.close().await;
        });
    }

    /// The joiner offered first, and its round holds the pair: the knock starts nothing.
    #[test]
    fn a_knock_of_a_joiner_that_an_inbound_round_holds_costs_nothing() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let joiner = SecretKey::generate().public();
            let _inbound = state
                .webrtc_admission
                .try_admit(joiner, &webrtc)
                .expect("the round of the joiner");

            holder
                .knocked(&mut state, joiner, beacon::Lane::WebRtc, 0)
                .await;

            assert!(holder.params.doors.may_pass(joiner), "it took the cooldown");
            assert!(
                state.door_links.join_allowed(Instant::now()),
                "it took the Join of the interval"
            );
            assert!(state.door_links.waiting.is_empty(), "it set a deadline");
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn each_answer_of_a_door_counts_as_one_wake() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let us = endpoint_id(9);

        take_door_answer(&mut state, us, false, None);
        assert_eq!(state.idle.ext.other, 1, "a knock that was given up");

        let answer = beacon::DoorAnswer {
            holder: endpoint_id(2),
            room: beacon::HolderRoom::Free,
        };
        take_door_answer(&mut state, us, false, Some(answer));
        assert_eq!(state.idle.ext.other, 2, "an answer");
    }

    #[test]
    fn a_knock_that_is_dropped_counts_as_one_wake() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            // A knock of our own id is dropped at once.
            let own = holder.endpoint.id();

            holder
                .knocked(&mut state, own, beacon::Lane::AsItIs, 8)
                .await;

            assert_eq!(state.idle.ext.other, 1, "a dropped knock");
            holder.endpoint.close().await;
        });
    }

    /// A round can be taken back between the queueing of its success and the loop that reads it.
    #[test]
    fn a_success_of_a_round_that_was_taken_back_starts_nothing() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let joiner = SecretKey::generate().public();
            let ended = state.webrtc_admission.try_admit(joiner, &webrtc);
            let round = ended.expect("a round").epoch();
            state
                .webrtc_admission
                .take_back_round(joiner, round, &webrtc);
            state.direct.insert(joiner, DirectState::Pending);
            let queued = probe::DirectOutcome {
                peer: joiner,
                direct: true,
                answered: false,
                running: None,
                round: Some(round),
            };

            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(
                state.direct.get(&joiner),
                Some(&DirectState::Pending),
                "the pair was marked direct by a stale round"
            );
            holder.endpoint.close().await;
        });
    }

    /// The outcome of a round of `peer` that ended by itself, read when its session is gone.
    async fn read_after_the_session_went(record: DirectState) -> (Option<DirectState>, bool) {
        let holder = Holder::new().await;
        let mut state = testing::fresh_state();
        let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
        state.webrtc = Some(webrtc.clone());
        let peer = SecretKey::generate().public();
        let ended = state.webrtc_admission.try_admit(peer, &webrtc);
        let round = ended.expect("a round").epoch();
        state.direct.insert(peer, record);
        let queued = probe::DirectOutcome {
            peer,
            direct: true,
            answered: false,
            running: None,
            round: Some(round),
        };

        probe::on_outcome(queued, &mut state, &holder.context(8)).await;

        let read = (
            state.direct.get(&peer).copied(),
            state.relink_on_cooldown(peer, Instant::now()),
        );
        holder.endpoint.close().await;
        read
    }

    /// The ceiling or the idle sweep took the session before the loop read the success.
    #[test]
    fn a_member_whose_session_was_evicted_first_is_still_grafted() {
        run(async {
            let read = Box::pin(read_after_the_session_went(DirectState::Pending)).await;
            assert_eq!(
                read,
                (Some(DirectState::Direct), true),
                "nothing runs for it"
            );
        });
    }

    /// UDP took over: the session went and the pair is marked direct already.
    #[test]
    fn a_success_whose_session_udp_replaced_is_still_grafted() {
        run(async {
            let read = Box::pin(read_after_the_session_went(DirectState::Direct)).await;
            assert_eq!(read, (Some(DirectState::Direct), true), "the graft is lost");
        });
    }

    /// The sample dropped the slot of a taken-back round, and a later rung probes the peer.
    #[test]
    fn a_success_of_a_dropped_slot_leaves_the_probe_that_runs() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let peer = SecretKey::generate().public();
            let ended = state.webrtc_admission.try_admit(peer, &webrtc);
            let round = ended.expect("a round").epoch();
            state.webrtc_admission.take_back_round(peer, round, &webrtc);
            // The idle sweep samples, which drops the slot that nothing holds.
            drop(
                state
                    .webrtc_admission
                    .idle_sessions(Instant::now(), Duration::ZERO),
            );
            let dropped = state.webrtc_admission.is_live_round(peer, round);
            assert!(dropped, "the slot is still there");
            state.direct.insert(peer, DirectState::Pending);
            // Arc: the state holds a `Weak` of it, the mark of a probe in flight.
            let mark = Arc::new(());
            state.direct_probes.insert(peer, Arc::downgrade(&mark));
            let queued = probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: None,
                round: Some(round),
            };

            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(
                state.direct.get(&peer),
                Some(&DirectState::Pending),
                "the old success gave the verdict of the probe"
            );
            holder.endpoint.close().await;
        });
    }

    /// UDP took over the session while a probe of the pair still runs, which may then say no.
    #[test]
    fn a_success_whose_session_udp_replaced_is_grafted_while_a_probe_runs() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let peer = SecretKey::generate().public();
            let ended = state.webrtc_admission.try_admit(peer, &webrtc);
            let round = ended.expect("a round").epoch();
            state.direct.insert(peer, DirectState::Direct);
            // Arc: the state holds a `Weak` of it, the mark of a probe in flight.
            let mark = Arc::new(());
            state.direct_probes.insert(peer, Arc::downgrade(&mark));
            let queued = probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: None,
                round: Some(round),
            };

            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            let grafted = state.relink_on_cooldown(peer, Instant::now());
            assert!(grafted, "the graft is lost");
            holder.endpoint.close().await;
        });
    }

    /// No probe runs to give another verdict, and the sample dropped the slot.
    #[test]
    fn a_success_of_a_taken_back_round_leaves_a_relay_only_peer() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let peer = SecretKey::generate().public();
            let ended = state.webrtc_admission.try_admit(peer, &webrtc);
            let round = ended.expect("a round").epoch();
            state.webrtc_admission.take_back_round(peer, round, &webrtc);
            // The idle sweep samples, which drops the slot that nothing holds.
            drop(
                state
                    .webrtc_admission
                    .idle_sessions(Instant::now(), Duration::ZERO),
            );
            state.direct.insert(peer, DirectState::RelayOnly);
            let queued = probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: None,
                round: Some(round),
            };

            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(
                state.direct.get(&peer),
                Some(&DirectState::RelayOnly),
                "a taken-back round grafted the peer"
            );
            holder.endpoint.close().await;
        });
    }

    /// The verdict of the knock's probe can wait in its channel when the deadline forgets the
    /// joiner.
    #[test]
    fn a_probe_verdict_queued_before_the_deadline_starts_nothing() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            let mark = state.direct_probes.get(&joiner).and_then(Weak::upgrade);
            assert!(mark.is_some(), "no probe started");
            let queued = probe::DirectOutcome {
                peer: joiner,
                direct: true,
                answered: false,
                running: mark,
                round: None,
            };
            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(state.direct.get(&joiner), None, "it is marked again");
            holder.endpoint.close().await;
        });
    }

    /// Ids are free: the record of a round that failed must not outlive the joiner.
    #[test]
    fn the_deadline_forgets_the_failed_round_of_a_fresh_joiner() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            state.webrtc_admission.note_round_failed(joiner);

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            let failed = state.webrtc_admission.has_failed_round(&joiner);
            assert!(!failed, "the id of the joiner stays");
            holder.endpoint.close().await;
        });
    }

    /// A dial hint of a refused nickname binds the endpoint, and it is no member address.
    #[test]
    fn a_fresh_joiner_that_is_bound_but_no_member_keeps_its_pool_entry() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            let author = testing::test_key("refused");
            state.retain_refused_endpoint(author, EndpointAddr::new(joiner));
            state.unicast_pool.note_addr(&EndpointAddr::new(joiner));

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);
            lifecycle::end_pending_endpoints(&mut state).await;

            let kept = state.unicast_pool.has_addr(joiner);
            assert!(kept, "a bound endpoint lost its entry of the pool");
            holder.endpoint.close().await;
        });
    }

    /// The deadline queues the teardown of the pool, and a new knock comes before the drain.
    #[test]
    fn a_new_dial_of_a_joiner_takes_its_pool_entry_back_from_the_teardown() {
        run(async {
            let mut holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);
            // The cooldown of the first knock is not under test.
            holder.params.doors = beacon::DoorPlan::none();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            assert!(state.door_links.waiting.contains_key(&joiner), "no dial");
            // The entry of the pool that the new attempt made.
            state.unicast_pool.note_addr(&EndpointAddr::new(joiner));

            lifecycle::end_pending_endpoints(&mut state).await;

            assert!(
                state.unicast_pool.has_addr(joiner),
                "the teardown of the first knock took the entry of the second"
            );
            holder.endpoint.close().await;
        });
    }

    /// A joiner that a knock dials for a lane: the round of the knock holds its slot.
    async fn knocked_for_a_lane(
        holder: &Holder,
        state: &mut EventLoopState,
        webrtc: &WebRtcHandle,
        joiner: EndpointId,
    ) {
        state.relay_transport = PayloadPath::DirectOnly;
        state.webrtc = Some(webrtc.clone());
        holder.knocked(state, joiner, beacon::Lane::WebRtc, 8).await;
        assert!(state.webrtc_admission.holds_round(joiner), "no round");
    }

    #[test]
    fn a_round_of_the_joiner_that_replaced_ours_survives_the_deadline() {
        run(async {
            let holder = Holder::new().await;
            let joiner = SignalPeer::new().await;
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            let mut state = testing::fresh_state();
            knocked_for_a_lane(&holder, &mut state, &webrtc, joiner.id()).await;
            assert!(
                state.webrtc_admission.preempt_offer(joiner.id()),
                "our round was not given up"
            );
            let _inbound = state
                .webrtc_admission
                .try_admit(joiner.id(), &webrtc)
                .expect("the round of the joiner");
            joiner.attach_to(&webrtc).await;

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(
                state.webrtc_admission.holds_round(joiner.id()),
                "its round was cancelled"
            );
            assert!(webrtc.has_session(&joiner.id()), "its session was detached");
            joiner.close().await;
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn the_late_round_and_session_of_a_knock_are_taken_back() {
        run(async {
            let holder = Holder::new().await;
            let joiner = SignalPeer::new().await;
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            let mut state = testing::fresh_state();
            knocked_for_a_lane(&holder, &mut state, &webrtc, joiner.id()).await;
            joiner.attach_to(&webrtc).await;

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(
                !state.webrtc_admission.holds_round(joiner.id()),
                "the round goes on"
            );
            assert!(!webrtc.has_session(&joiner.id()), "the session stays");
            joiner.close().await;
            holder.endpoint.close().await;
        });
    }

    /// The knock started a probe of IP: a session of the joiner is none of its own.
    #[test]
    fn a_knock_that_started_no_round_takes_no_session_back() {
        run(async {
            let holder = Holder::new().await;
            let joiner = SignalPeer::new().await;
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            let mut state = testing::fresh_state();
            state.webrtc = Some(webrtc.clone());
            holder
                .knocked(&mut state, joiner.id(), beacon::Lane::AsItIs, 8)
                .await;
            assert!(!state.webrtc_admission.holds_round(joiner.id()), "a round");
            joiner.attach_to(&webrtc).await;

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(webrtc.has_session(&joiner.id()), "its session was detached");
            joiner.close().await;
            holder.endpoint.close().await;
        });
    }

    /// A state that links to `joiner` through a lane, with 1 unit of its ceiling, and where its
    /// verdicts arrive.
    fn one_unit_lane(
        webrtc: &WebRtcHandle,
    ) -> (
        EventLoopState,
        mpsc::UnboundedReceiver<probe::DirectOutcome>,
    ) {
        let mut state = testing::fresh_state();
        state.relay_transport = PayloadPath::DirectOnly;
        state.local_udp_transport = UdpTransport::Absent;
        state.webrtc = Some(webrtc.clone());
        state.webrtc_admission = SignalAdmission::new(1);
        let (verdicts, read) = mpsc::unbounded_channel();
        state.direct_proven = verdicts;
        (state, read)
    }

    /// Give the round of `peer` the time to end.
    async fn round_ends(state: &EventLoopState, peer: EndpointId) {
        for _ in 0..200 {
            if !state.webrtc_admission.holds_round(peer) {
                return;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the round goes on");
    }

    /// The ceiling is free when the round of a knock starts, and full when it ends.
    #[test]
    fn a_round_of_a_knock_evicts_nobody_when_the_last_unit_went_while_it_ran() {
        run(async {
            let joiner = SignalPeer::new().await;
            let other = SignalPeer::new().await;
            let (endpoint, webrtc) = endpoint_with_webrtc().await;
            let holder = Holder::on(endpoint).await;
            let (mut state, mut verdicts) = one_unit_lane(&webrtc);
            // Attached, and it takes its unit only while the round of the knock runs.
            other.attach_to(&webrtc).await;
            let address = joiner.address();
            let ensured = probe::ensure_direct_from(
                &mut state,
                &holder.context(8),
                joiner.id(),
                &address,
                Origin::Door,
            );
            assert!(
                matches!(ensured, probe::Ensured::Dialing(Some(_))),
                "{ensured:?}"
            );
            state.webrtc_admission.note_success(other.id());

            round_ends(&state, joiner.id()).await;

            assert_eq!(
                state.webrtc_admission.ledger().session_peers,
                vec![other.id()],
                "the other peer lost its unit"
            );
            assert!(webrtc.has_session(&other.id()), "its session is gone");
            assert!(!webrtc.has_session(&joiner.id()), "the session stays");
            assert!(verdicts.try_recv().is_err(), "a verdict was sent");
            other.close().await;
            joiner.close().await;
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_round_of_a_knock_takes_a_free_unit() {
        run(async {
            let joiner = SignalPeer::new().await;
            let (endpoint, webrtc) = endpoint_with_webrtc().await;
            let holder = Holder::on(endpoint).await;
            let (mut state, mut verdicts) = one_unit_lane(&webrtc);
            let address = joiner.address();
            probe::ensure_direct_from(
                &mut state,
                &holder.context(8),
                joiner.id(),
                &address,
                Origin::Door,
            );

            round_ends(&state, joiner.id()).await;

            assert_eq!(
                state.webrtc_admission.ledger().session_peers,
                vec![joiner.id()],
                "the session took no unit"
            );
            assert!(webrtc.has_session(&joiner.id()), "no session");
            assert!(verdicts.try_recv().is_ok(), "no verdict");
            joiner.close().await;
            holder.endpoint.close().await;
        });
    }

    /// The session that outlives the deadline is the joiner's own: what carries it is not closed.
    #[test]
    fn a_fresh_joiner_whose_own_session_lives_keeps_its_pool_entry() {
        run(async {
            let holder = Holder::new().await;
            let joiner = SignalPeer::new().await;
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            let mut state = testing::fresh_state();
            knocked_for_a_lane(&holder, &mut state, &webrtc, joiner.id()).await;
            assert!(
                state.webrtc_admission.preempt_offer(joiner.id()),
                "our round was not given up"
            );
            let inbound = state
                .webrtc_admission
                .try_admit(joiner.id(), &webrtc)
                .expect("the round of the joiner");
            joiner.attach_to(&webrtc).await;
            drop(inbound);
            // The entry of the pool that rides the session.
            state
                .unicast_pool
                .note_addr(&EndpointAddr::new(joiner.id()));
            // What the knock's own dial can leave: a verdict, and a graft that got no answer.
            state.direct.insert(joiner.id(), DirectState::Direct);
            state.graft_backoff.asked(joiner.id(), Instant::now());

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);
            lifecycle::end_pending_endpoints(&mut state).await;

            assert!(
                state.unicast_pool.has_addr(joiner.id()),
                "the entry of the pool is gone"
            );
            assert!(webrtc.has_session(&joiner.id()), "its session was detached");
            assert!(!state.direct.contains_key(&joiner.id()), "the mark stays");
            assert_eq!(state.graft_backoff.len(), 0, "the graft record stays");
            assert!(
                state.address_book.get_endpoint_info(joiner.id()).is_none(),
                "the address of the knock stays"
            );
            joiner.close().await;
            holder.endpoint.close().await;
        });
    }

    /// The answering side detaches its session when UDP won: the pair is direct, and the frame that
    /// is held for it waits for this outcome.
    #[test]
    fn an_answered_outcome_flushes_also_when_its_session_is_gone() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.webrtc = Some(lookup::build_webrtc_handle(holder.endpoint.id()));
            let peer = SecretKey::generate().public();
            state.want_lane_session(peer, Instant::now());
            let queued = probe::DirectOutcome {
                peer,
                direct: true,
                answered: true,
                running: None,
                round: None,
            };

            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(
                state.direct.get(&peer),
                Some(&DirectState::Direct),
                "the outcome was dropped"
            );
            holder.endpoint.close().await;
        });
    }

    /// Ids are free, so the book has a bound, but it never costs a member its address.
    #[test]
    fn later_knocks_do_not_take_the_address_of_a_member() {
        run(async {
            let mut holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let member = SecretKey::generate().public();
            holder
                .knocked(&mut state, member, beacon::Lane::AsItIs, 1024)
                .await;
            state
                .peer_endpoints
                .insert(testing::nick("member"), EndpointAddr::new(member));

            for _ in 0..DOOR_COOLDOWN_SLOTS {
                let joiner = SecretKey::generate().public();
                // A budget of its own for each: the bound of the book is what is under test.
                holder.params.doors = beacon::DoorPlan::none();
                holder
                    .knocked(&mut state, joiner, beacon::Lane::AsItIs, 1024)
                    .await;
            }

            assert!(
                !state.door_links.booked.contains(&member),
                "no knock evicted the member from the record of the knocks"
            );
            assert!(
                state.address_book.get_endpoint_info(member).is_some(),
                "the address of a member was evicted"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_peer_that_a_later_rung_waits_for_keeps_what_it_has() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 0)
                .await;
            state.later_rungs.join_wanted.insert(joiner);

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(
                state.direct.contains_key(&joiner),
                "its dial was taken back"
            );
            assert!(
                state.address_book.get_endpoint_info(joiner).is_some(),
                "its address was taken back"
            );
            holder.endpoint.close().await;
        });
    }

    /// Ids are free: a joiner that never links leaves no state behind, whatever its dial found.
    #[test]
    fn a_joiner_that_never_links_leaves_no_state() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let joiner = SecretKey::generate().public();
            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;
            // The probe answered, and the graft that it asked for got no answer.
            state.direct.insert(joiner, DirectState::Direct);
            state.graft_backoff.asked(joiner, Instant::now());

            expire(&mut state, Instant::now() + DOOR_LINK_DEADLINE);

            assert!(
                !state.direct.contains_key(&joiner),
                "its direct state stays"
            );
            assert_eq!(state.graft_backoff.len(), 0, "its graft backoff stays");
            assert!(
                state.address_book.get_endpoint_info(joiner).is_none(),
                "its address stays"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn a_second_holder_does_not_extend_a_hold_that_runs() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();
        assert!(links.hold_claim_for(endpoint_id(2), start), "the first");
        let later = start + Duration::from_secs(10);

        assert!(!links.hold_claim_for(endpoint_id(3), later), "a new hold");

        let end = start + DOOR_CLAIM_HOLD;
        assert!(!links.holds_claim(end), "the hold was extended");
        assert!(
            !links.hold_claim_for(endpoint_id(3), end),
            "a holder that was seen holds nothing"
        );
        assert!(
            links.hold_claim_for(endpoint_id(4), end),
            "a holder not yet seen does, after the hold"
        );
    }

    #[test]
    fn a_dial_takes_the_cooldown_and_a_knock_without_one_does_not() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let dialled = SecretKey::generate().public();
            holder
                .knocked(&mut state, dialled, beacon::Lane::AsItIs, 8)
                .await;
            assert!(
                !holder.params.doors.may_pass(dialled),
                "a dial started with no cooldown"
            );

            state.relay_transport = PayloadPath::DirectOnly;
            let busy = busy_rounds(&holder, &mut state);
            let dropped = SecretKey::generate().public();
            holder
                .knocked(&mut state, dropped, beacon::Lane::WebRtc, 8)
                .await;
            assert!(
                holder.params.doors.may_pass(dropped),
                "a knock with no dial took the cooldown"
            );
            drop(busy);
            holder.endpoint.close().await;
        });
    }

    /// A probe of the joiner runs already: its knock adds no dial.
    #[test]
    fn a_knock_of_a_joiner_that_is_being_dialled_costs_nothing() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            let joiner = SecretKey::generate().public();
            state.direct.insert(joiner, DirectState::Pending);
            let running = Arc::new(()); // As a probe task holds it: the state sees that one runs.
            state.direct_probes.insert(joiner, Arc::downgrade(&running));

            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 0)
                .await;

            assert!(
                state.door_links.join_allowed(Instant::now()),
                "it took the Join of the interval"
            );
            assert!(
                state.door_links.waiting.is_empty(),
                "it set a deadline on the running probe"
            );
            assert!(holder.params.doors.may_pass(joiner), "it took the cooldown");
            holder.endpoint.close().await;
        });
    }

    /// A `Pending` with no probe and no round waits for nothing: the knock dials.
    #[test]
    fn a_knock_of_a_joiner_with_a_stale_pending_starts_a_dial() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            let joiner = SecretKey::generate().public();
            state.direct.insert(joiner, DirectState::Pending);

            holder
                .knocked(&mut state, joiner, beacon::Lane::AsItIs, 8)
                .await;

            assert!(state.probe_in_flight(joiner), "no probe started");
            assert!(
                state.door_links.waiting.contains_key(&joiner),
                "the dial has no deadline"
            );
            holder.endpoint.close().await;
        });
    }

    /// The same for a knock that asks for a lane, with no `WebRTC` to serve it: nothing would ever
    /// take the mark away.
    #[test]
    fn a_knock_takes_a_stale_pending_away() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            let joiner = SecretKey::generate().public();
            state.direct.insert(joiner, DirectState::Pending);

            holder
                .knocked(&mut state, joiner, beacon::Lane::WebRtc, 8)
                .await;

            assert!(!state.direct.contains_key(&joiner), "the mark stays");
            holder.endpoint.close().await;
        });
    }

    /// Ids are free: a record that no sweep finds again grows with each peer that failed and left.
    #[test]
    fn a_forgotten_endpoint_leaves_no_record_of_a_failed_round() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let peer = endpoint_id(3);
        state.webrtc_admission.note_round_failed(peer);

        state.forget_endpoint_state(peer);

        assert!(
            !state.webrtc_admission.has_failed_round(&peer),
            "the record of a peer that is gone stays"
        );
    }

    /// Control: a peer that comes back in the same process has the same id, so the wait after its
    /// refusal holds.
    #[test]
    fn control_a_forgotten_endpoint_keeps_its_wait_after_a_refusal() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let peer = endpoint_id(3);
        state.webrtc_admission.note_refused(peer);

        state.forget_endpoint_state(peer);

        assert!(
            state.webrtc_admission.on_refusal_cooldown(&peer),
            "the wait after a refusal ended with the departure"
        );
    }

    /// A node on a relay that is lookup only, and a member that only the lane reaches. The round
    /// of the member ended with no verdict, and nobody wants its session any more.
    fn lane_wait_with_no_round(holder: &Holder, marked: bool) -> (EventLoopState, EndpointAddr) {
        let mut state = testing::fresh_state();
        let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
        state.webrtc = Some(webrtc.clone());
        state.relay_transport = PayloadPath::DirectOnly;
        state.local_udp_transport = UdpTransport::Present;
        state.unicast_pool = UnicastPool::new(holder.endpoint.clone(), false);
        let address =
            EndpointAddr::new(SecretKey::generate().public()).with_relay_url(holder.relay.clone());
        state
            .peer_endpoints
            .insert(testing::nick("member"), address.clone());
        let started = probe::ensure_direct(&mut state, &holder.context(8), address.id, &address);
        let probe::Ensured::Dialing(Some(round)) = started else {
            panic!("the lane member got no round: {started:?}");
        };
        state
            .webrtc_admission
            .take_back_round(address.id, round, &webrtc);
        state.webrtc_admission.forget_pace(address.id);
        assert_eq!(state.webrtc_admission.in_flight(), 0, "a round still runs");
        let past_the_want = Instant::now()
            .checked_sub(Duration::from_secs(61))
            .expect("the clock runs for more than 61 s");
        state.want_lane_session(address.id, past_the_want);
        assert_eq!(
            state.direct.get(&address.id),
            Some(&DirectState::Pending),
            "the first pass marks the member"
        );
        if !marked {
            state.direct.remove(&address.id);
        }
        (state, address)
    }

    /// The rounds that the 2 retry passes of a tick start.
    async fn rounds_of_a_tick(marked: bool) -> usize {
        let holder = Holder::new().await;
        let (mut state, _address) = lane_wait_with_no_round(&holder, marked);
        let context = holder.context(8);
        retry::retry_sessions(&mut state, &context);
        probe::retry_direct(&mut state, &context, false).await;
        let rounds = state.webrtc_admission.in_flight();
        state.webrtc_admission.close();
        holder.endpoint.close().await;
        rounds
    }

    #[test]
    fn control_an_unmarked_lane_member_is_offered_again() {
        run(async {
            assert_eq!(
                Box::pin(rounds_of_a_tick(false)).await,
                1,
                "the tick offers nothing"
            );
        });
    }

    #[test]
    fn a_lane_member_whose_round_failed_is_offered_again_after_the_want_ends() {
        run(async {
            assert_eq!(
                Box::pin(rounds_of_a_tick(true)).await,
                1,
                "the member waits for ever"
            );
        });
    }

    /// How many of `ticks` retry ticks start a round with the member. Each round fails at once.
    async fn rounds_of_ticks(
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
        member: EndpointId,
        ticks: usize,
    ) -> usize {
        let mut rounds = 0;
        for _ in 0..ticks {
            retry::retry_sessions(state, context);
            probe::retry_direct(state, context, false).await;
            rounds += state.webrtc_admission.in_flight();
            state.webrtc_admission.give_up_rounds_of(member);
        }
        rounds
    }

    /// **The pace of the offers bounds the retry of a lane member whose rounds fail.** No tick inside the wait offers,
    /// the first tick after it does, and that offer starts the next wait.
    #[test]
    fn a_lane_member_whose_rounds_fail_gets_one_offer_for_each_wait() {
        run(async {
            let holder = Holder::new().await;
            let (mut state, address) = lane_wait_with_no_round(&holder, true);
            let context = holder.context(8);
            let member = address.id;
            let now = Instant::now();
            state.webrtc_admission.wait_longest_since(member, now);
            assert_eq!(
                rounds_of_ticks(&mut state, &context, member, 10).await,
                0,
                "a tick inside the wait offers"
            );

            state.webrtc_admission.forget_pace(member);
            let past = now.checked_sub(ALIVE_INTERVAL);
            state
                .webrtc_admission
                .wait_longest_since(member, past.expect("the clock runs for long enough"));
            assert_eq!(
                rounds_of_ticks(&mut state, &context, member, 10).await,
                1,
                "the wait is over: 1 offer, and the next wait holds the other ticks"
            );
            state.webrtc_admission.close();
            holder.endpoint.close().await;
        });
    }

    async fn rounds_of_a_rebridge(marked: bool) -> usize {
        let holder = Holder::new().await;
        let (mut state, _address) = lane_wait_with_no_round(&holder, marked);
        heal::rebridge_known(&mut state, &holder.context(8)).await;
        let rounds = state.webrtc_admission.in_flight();
        state.webrtc_admission.close();
        holder.endpoint.close().await;
        rounds
    }

    #[test]
    fn control_a_rebridge_offers_to_an_unmarked_lane_member() {
        run(async {
            assert_eq!(Box::pin(rounds_of_a_rebridge(false)).await, 1, "no offer");
        });
    }

    #[test]
    fn a_rebridge_offers_to_a_lane_member_whose_round_failed() {
        run(async {
            assert_eq!(
                Box::pin(rounds_of_a_rebridge(true)).await,
                1,
                "the mark holds it back"
            );
        });
    }

    async fn probed_at_an_ip_address(marked: bool) -> bool {
        let holder = Holder::new().await;
        let (mut state, address) = lane_wait_with_no_round(&holder, marked);
        let with_ip = address.with_ip_addr("127.0.0.1:9".parse().expect("a literal address"));
        let _ = probe::ensure_direct(&mut state, &holder.context(8), with_ip.id, &with_ip);
        let probed = state
            .direct_probes
            .get(&with_ip.id)
            .is_some_and(|mark| mark.strong_count() > 0);
        state.webrtc_admission.close();
        holder.endpoint.close().await;
        probed
    }

    #[test]
    fn control_an_unmarked_member_is_probed_at_its_ip_address() {
        run(async {
            assert!(probed_at_an_ip_address(false).await, "no probe");
        });
    }

    #[test]
    fn a_member_that_waited_for_the_lane_is_probed_at_its_new_ip_address() {
        run(async {
            assert!(probed_at_an_ip_address(true).await, "it waits for no probe");
        });
    }

    /// **A node at its ceiling probes nobody, and a `Pending` mark that waits for nothing does not hold the peer back
    /// after that**: the next call with a free unit starts the probe.
    #[test]
    fn a_peer_with_a_stale_pending_is_probed_when_a_full_node_has_room_again() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            state.local_udp_transport = UdpTransport::Present;
            state.unicast_pool = UnicastPool::new(holder.endpoint.clone(), false);
            let admission = SignalAdmission::new(1);
            state.unicast_pool.set_admission(admission.clone());
            admission.set_neighbors(&HashSet::from([endpoint_id(8)]));
            let nobody: SocketAddr = "127.0.0.1:9".parse().expect("a literal address");
            let address = EndpointAddr::new(endpoint_id(9)).with_ip_addr(nobody);
            state.direct.insert(address.id, DirectState::Pending);
            let context = holder.context(8);

            let at_the_ceiling = probe::ensure_direct(&mut state, &context, address.id, &address);

            assert_eq!(at_the_ceiling, probe::Ensured::Nothing, "at the ceiling");
            assert!(!state.probe_in_flight(address.id), "a full node probes");
            admission.set_neighbors(&HashSet::new());

            let with_room = probe::ensure_direct(&mut state, &context, address.id, &address);

            assert_eq!(with_room, probe::Ensured::Dialing(None), "with a free unit");
            assert!(state.probe_in_flight(address.id), "the mark holds it back");
            holder.endpoint.close().await;
        });
    }

    /// **A peer has one probe at a time**, for any number of calls. The probe ends with a verdict, and one with no direct
    /// path makes the peer `RelayOnly`.
    #[test]
    fn a_peer_that_is_probed_gets_no_second_probe() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            state.relay_transport = PayloadPath::DirectOnly;
            state.local_udp_transport = UdpTransport::Present;
            state.unicast_pool = UnicastPool::new(holder.endpoint.clone(), false);
            let nobody: SocketAddr = "127.0.0.1:9".parse().expect("a literal address");
            let address = EndpointAddr::new(endpoint_id(9)).with_ip_addr(nobody);
            let context = holder.context(8);
            let _ = probe::ensure_direct(&mut state, &context, address.id, &address);
            let first = state.direct_probes.get(&address.id).cloned();
            let first = first.expect("the first call starts a probe");

            for _ in 0..10 {
                let _ = probe::ensure_direct(&mut state, &context, address.id, &address);
            }

            let last = state.direct_probes.get(&address.id).expect("a probe");
            assert!(last.ptr_eq(&first), "a call started a second probe");

            let unproven = probe::DirectOutcome {
                peer: address.id,
                direct: false,
                answered: false,
                running: first.upgrade(),
                round: None,
            };
            probe::on_outcome(unproven, &mut state, &context).await;
            assert_eq!(
                state.direct.get(&address.id),
                Some(&DirectState::RelayOnly),
                "the verdict leaves the member in wait"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn the_round_of_a_member_that_left_grafts_nobody() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let webrtc = lookup::build_webrtc_handle(holder.endpoint.id());
            state.webrtc = Some(webrtc.clone());
            let peer = SecretKey::generate().public();
            let guard = state
                .webrtc_admission
                .try_admit(peer, &webrtc)
                .expect("a round");
            state.direct.insert(peer, DirectState::Pending);

            lifecycle::end_departed_endpoint(&mut state, &holder.context(8), peer).await;
            assert_eq!(state.direct.get(&peer), None, "the goodbye clears the mark");
            assert_eq!(
                state.webrtc_admission.in_flight(),
                0,
                "the round still holds the slot"
            );
            let queued = probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: None,
                round: Some(guard.epoch()),
            };
            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(
                state.direct.get(&peer),
                None,
                "a member that left is proven and grafted again"
            );
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn the_probe_of_a_member_that_left_grafts_nobody() {
        run(async {
            let holder = Holder::new().await;
            let mut state = testing::fresh_state();
            let peer = SecretKey::generate().public();
            // Arc: the outcome and the state each hold the mark of the probe.
            let mark = Arc::new(());
            state.direct.insert(peer, DirectState::Pending);
            state.direct_probes.insert(peer, Arc::downgrade(&mark));

            lifecycle::end_departed_endpoint(&mut state, &holder.context(8), peer).await;
            let queued = probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: Some(mark),
                round: None,
            };
            probe::on_outcome(queued, &mut state, &holder.context(8)).await;

            assert_eq!(
                state.direct.get(&peer),
                None,
                "a member that left is proven and grafted again"
            );
            holder.endpoint.close().await;
        });
    }
}
