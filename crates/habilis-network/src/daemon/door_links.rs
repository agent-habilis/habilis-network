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
    /// The joiners whose link is a `Join` past the ceiling, until the graft takes it.
    joins: HashSet<EndpointId>,
    last_join: Option<Instant>,
}

impl Default for DoorLinks {
    fn default() -> Self {
        Self {
            hold_until: None,
            held_for: BoundedFifoSet::new(DOOR_COOLDOWN_SLOTS),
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
        if !self.held_for.insert(holder) {
            return false;
        }
        self.hold_until = Some(now + DOOR_CLAIM_HOLD);
        true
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
    let relayed = lookup::relay_list(&params.lookups.relay_lookup)
        .fold(EndpointAddr::new(joiner), EndpointAddr::with_relay_url);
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
    if probe::ensure_direct(state, context, joiner, &known) {
        probe::graft_proven(state, context, joiner).await;
    } else if !state.direct.contains_key(&joiner) {
        // No room for a probe and no lane: nothing was dialled.
        state.door_links.joins.remove(&joiner);
        params.doors.give_back(joiner);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::DoorLinks;
    use crate::testing::endpoint_id;
    use crate::util::clock::Instant;
    use crate::util::tuning::{DOOR_CLAIM_HOLD, DOOR_JOIN_INTERVAL};

    #[test]
    fn a_holder_holds_the_claim_back_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut links = DoorLinks::default();

        assert!(links.hold_claim_for(endpoint_id(2), start), "the first answer");
        assert!(links.holds_claim(start), "it holds");
        let after = start + DOOR_CLAIM_HOLD;
        assert!(!links.holds_claim(after), "the hold ends");
        assert!(
            !links.hold_claim_for(endpoint_id(2), after),
            "the same holder did not link: it holds nothing again"
        );
        assert!(!links.holds_claim(after), "no new hold");
        assert!(links.hold_claim_for(endpoint_id(3), after), "another one does");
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
}
