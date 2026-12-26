//! What the doors make the event loop hold: a joiner holds its claim back after an answer, and a
//! holder links to the joiner of a knock.

use std::collections::HashSet;

use iroh::{EndpointAddr, EndpointId};

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::transport::probe;
use crate::util::bounded_fifo_set::BoundedFifoSet;
use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_CLAIM_HOLD, DOOR_COOLDOWN_SLOTS, DOOR_JOIN_INTERVAL};
use crate::{beacon, lookup};

use super::cohost_arm;

/// The state of both sides of the doors.
#[derive(Debug)]
pub(crate) struct DoorLinks {
    hold_until: Option<Instant>,
    /// The holders that held our claim back once. None of them does again.
    held_for: BoundedFifoSet<EndpointId>,
    /// We linked to a member once: no answer holds our claim any more.
    linked: bool,
    /// The joiners whose address a knock put in the book. Ids are free, so the oldest one goes.
    booked: BoundedFifoSet<EndpointId>,
    /// The joiners whose link is a `Join` past the ceiling, until the graft takes it.
    joins: HashSet<EndpointId>,
    last_join: Option<Instant>,
}

impl Default for DoorLinks {
    fn default() -> Self {
        Self {
            hold_until: None,
            held_for: BoundedFifoSet::new(DOOR_COOLDOWN_SLOTS),
            linked: false,
            booked: BoundedFifoSet::new(DOOR_COOLDOWN_SLOTS),
            joins: HashSet::new(),
            last_join: None,
        }
    }
}

impl DoorLinks {
    /// Whether an answer of a door holds our claim back at `now`.
    pub(crate) fn holds_claim(&self, now: Instant) -> bool {
        self.hold_until.is_some_and(|until| now < until)
    }

    /// A door named `holder`, which is not in our mesh. Returns whether that starts a hold: once
    /// for each holder.
    fn hold_claim_for(&mut self, holder: EndpointId, now: Instant) -> bool {
        if self.linked || !self.held_for.insert(holder) {
            return false;
        }
        self.hold_until = Some(now + DOOR_CLAIM_HOLD);
        true
    }

    /// The first link to a member is up: a hold has done its work, and if the holder leaves now,
    /// we take over as any member does.
    pub(crate) fn member_linked(&mut self) {
        self.linked = true;
        self.hold_until = None;
    }

    fn join_allowed(&self, now: Instant) -> bool {
        self.last_join
            .is_none_or(|at| now.saturating_duration_since(at) >= DOOR_JOIN_INTERVAL)
    }

    /// The link to `peer` is a `Join` from `now`, and the next one waits.
    fn start_join(&mut self, peer: EndpointId, now: Instant) {
        self.last_join = Some(now);
        self.joins.insert(peer);
    }

    /// Whether the link to `peer` is a `Join` that still waits.
    pub(crate) fn join_waits(&self, peer: EndpointId) -> bool {
        self.joins.contains(&peer)
    }

    /// The graft of `peer` takes its `Join`, if it has one.
    pub(crate) fn take_join(&mut self, peer: EndpointId) -> bool {
        self.joins.remove(&peer)
    }
}

/// A door named `holder` to us, a joiner. Returns whether our claim is now held back for it.
pub(super) fn note_door_answer(
    state: &mut EventLoopState,
    node: EndpointId,
    holds_beacon: bool,
    holder: EndpointId,
) -> bool {
    if holds_beacon || holder == node || state.holder_is_in_mesh(holder) {
        return false;
    }
    let held = state.door_links.hold_claim_for(holder, Instant::now());
    if held {
        tracing::info!(
            target: "habilis_network::beacon",
            node = %node.fmt_short(),
            holder = %holder.fmt_short(),
            "a door names a holder outside our mesh: the claim waits"
        );
    }
    held
}

/// Link to the joiner of `knock`, or drop the knock and give its cooldown back.
pub(super) async fn answer_knock(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    params: &beacon::RendezvousParams,
    holds_beacon: bool,
    knock: beacon::Knock,
) {
    let joiner = knock.joiner;
    let now = Instant::now();
    let at_ceiling = state.linked_endpoints.len() >= context.max_connections;
    if !holds_beacon
        || joiner == context.endpoint.id()
        || state.holder_is_in_mesh(joiner)
        || (at_ceiling && !state.door_links.join_allowed(now))
    {
        params.doors.give_back(joiner);
        return;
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
    // Every relay of the list of the mesh: the home of the joiner can be another than the one of
    // the door that it knocked on.
    let relays = lookup::relay_list(&params.lookups.relay_lookup);
    let relayed = relays.fold(EndpointAddr::new(joiner), EndpointAddr::with_relay_url);
    if state.address_book.get_endpoint_info(joiner).is_none()
        && let Some(oldest) = state.door_links.booked.insert_evicting(joiner)
        && !state.holder_is_in_mesh(oldest)
    {
        state.address_book.remove_endpoint_info(oldest);
    }
    lookup::add_peer_addr(&state.address_book, relayed.clone());
    // An address with relays only reads as a browser, so a joiner that asks for no lane is one of
    // unknown transports, as a holder on a later rung is.
    let known = match knock.lane {
        beacon::Lane::WebRtc => relayed,
        beacon::Lane::AsItIs => cohost_arm::address_to_try(state, joiner, relayed),
    };
    if at_ceiling {
        state.door_links.start_join(joiner, now);
    }
    // A refusal of an earlier link says nothing about a joiner that asks for one.
    state.graft_backoff.reset(joiner);
    if probe::ensure_direct(state, context, joiner, &known) == probe::Ensured::Graft {
        probe::graft_proven(state, context, joiner).await;
    } else if !state.direct.contains_key(&joiner) {
        // No room for a probe and no lane: nothing was dialled.
        state.door_links.joins.remove(&joiner);
        if state.door_links.booked.remove(&joiner) {
            state.address_book.remove_endpoint_info(joiner);
        }
        params.doors.give_back(joiner);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::{EndpointId, RelayUrl, SecretKey};
    use iroh_gossip::net::Gossip;
    use iroh_gossip::proto::TopicId;
    use tokio::sync::mpsc;

    use super::{DoorLinks, answer_knock, note_door_answer};
    use crate::daemon::handler_ctx::HandlerCtx;
    use crate::daemon::state::EventLoopState;
    use crate::gossip::event::SilentSink;
    use crate::protocol::MeshId;
    use crate::protocol::identity::Identity;
    use crate::protocol::meshes::{LookupOpts, RelayChoice};
    use crate::testing::{self, endpoint_id};
    use crate::transport::{MeshSender, PayloadPath};
    use crate::util::clock::Instant;
    use crate::util::tuning::{DOOR_CLAIM_HOLD, DOOR_COOLDOWN_SLOTS, DOOR_JOIN_INTERVAL};
    use crate::{beacon, lookup};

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
    fn a_holder_at_its_ceiling_starts_1_join_in_each_interval() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();

        assert!(links.join_allowed(start), "the first");
        links.start_join(endpoint_id(2), start);
        let early = start + DOOR_JOIN_INTERVAL.saturating_sub(Duration::from_millis(1));
        assert!(!links.join_allowed(early), "inside the interval");
        assert!(links.join_allowed(start + DOOR_JOIN_INTERVAL), "after it");
        assert!(links.join_waits(endpoint_id(2)), "the Join waits");
        assert!(links.take_join(endpoint_id(2)), "the graft takes it");
        assert!(!links.take_join(endpoint_id(2)), "once");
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
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: topic,
                id: secret.public(),
                secret,
                bind_ports: Vec::new(),
                lookups: LookupOpts::new(RelayChoice::Custom(vec![relay.clone()])),
                bind_options: lookup::TransportOpts::default(),
                relay_transport: PayloadPath::RelayAllowed,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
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
}
