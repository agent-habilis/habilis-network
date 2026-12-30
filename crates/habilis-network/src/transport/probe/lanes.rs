//! The lane offers of the probe.

use super::{grafts, regraft};
use crate::util::tuning;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::transport::webrtc;
use crate::transport::webrtc::session_policy::PassWant;

/// The members of `lane` that a pass offers a session to: at most
/// [`LANE_OFFERS_IN_FLIGHT`](crate::util::tuning::LANE_OFFERS_IN_FLIGHT) less the rounds in flight. A member that
/// gets no offer now comes last: the place would go to nobody. The answer is a snapshot: 2
/// members that both wait for the last free unit both read as ready, and the second one gets its offer at the next pass.
/// Such a member stays in the pass, because the
/// pass also takes a stale proof of a direct path back and moves a connection off the relay. The natives come before every browser
/// and each group is ordered by id, as in `next_fill`, from a random start, so that the members of a mesh do not all
/// offer to the same few. The others are left as they are: no mark, no want.
pub(crate) fn plan_lane_offers(
    state: &EventLoopState,
    context: &HandlerCtx<'_>,
    lane: Vec<iroh::EndpointAddr>,
    want: PassWant,
) -> Vec<iroh::EndpointAddr> {
    let budget = tuning::LANE_OFFERS_IN_FLIGHT.saturating_sub(state.webrtc_admission.in_flight());
    let pick = lane_pick();
    let local = context.endpoint.id();
    let (ready, waiting): (Vec<_>, Vec<_>) = lane
        .into_iter()
        .partition(|address| webrtc::negotiate_session::offers_now(state, local, address, want));
    let mut offers = Vec::new();
    for group in [ready, waiting] {
        offers.extend(order_offers(
            group,
            webrtc::lane_needs::needs_webrtc_lane,
            |address| address.id,
            budget.saturating_sub(offers.len()),
            pick,
        ));
    }
    offers
}

/// The first `budget` members of `lane` in the order of an offer: the members that are not `is_browser` first, then
/// the browsers, each group ordered by `id_of` and rotated by `pick`.
fn order_offers<Member, Rank: Ord>(
    lane: Vec<Member>,
    is_browser: impl Fn(&Member) -> bool,
    id_of: impl Fn(&Member) -> Rank,
    budget: usize,
    pick: usize,
) -> Vec<Member> {
    let (mut browsers, mut natives): (Vec<_>, Vec<_>) = lane.into_iter().partition(is_browser);
    let mut ordered = Vec::new();
    for group in [&mut natives, &mut browsers] {
        group.sort_unstable_by_key(|member| id_of(member));
        if let Some(start) = pick.checked_rem(group.len()) {
            group.rotate_left(start);
        }
        ordered.append(group);
    }
    ordered.truncate(budget);
    ordered
}

/// The random start of a pass over the lane members.
fn lane_pick() -> usize {
    let start: u32 = rand::random();
    usize::try_from(start).unwrap_or_default()
}

/// The candidates of a retry pass that need an offered session: a lane pair, and no session yet.
pub(crate) fn is_lane_offer(state: &EventLoopState, address: &iroh::EndpointAddr) -> bool {
    (webrtc::lane_needs::needs_webrtc_lane(address)
        || webrtc::lane_needs::local_needs_webrtc_lane(state.local_udp_transport))
        && !state
            .webrtc
            .as_ref()
            .is_some_and(|handle| handle.has_session(&address.id))
}

/// One member of a retry pass: `ensure_direct`, and the graft if the path is proven.
pub(crate) async fn retry_one(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    address: iroh::EndpointAddr,
    distrust_links: bool,
) {
    if distrust_links {
        state.direct.remove(&address.id);
    }
    if grafts::ensure_direct(state, context, address.id, &address) == grafts::Ensured::Graft {
        grafts::graft_proven(state, context, address.id).await;
    }
}

/// Offer a session to the lane members that a pass left out, as far as the rounds in flight
/// allow. The event loop calls this when a round ends, whatever its end (see
/// [`SignalAdmission::slot_freed`](crate::transport::admission::SignalAdmission::slot_freed)), so that the
/// next members do not wait for the alive tick. The members are not served in a fair order: the
/// random start spreads the load, and nothing more is promised.
pub(crate) async fn top_up_lane_offers(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    if state.relay_transport.relay_allowed() || state.webrtc.is_none() {
        return;
    }
    let lane: Vec<_> =
        regraft::retry_candidates(state, context.rendezvous_id, context.max_connections, false)
            .into_iter()
            .filter(|address| is_lane_offer(state, address))
            .collect();
    for address in plan_lane_offers(state, context, lane, PassWant::Marked) {
        retry_one(state, context, address, false).await;
    }
}

#[cfg(test)]
mod tests {
    use super as lanes;

    /// A member of a test lane: its id and whether it is a browser.
    type Member = (u8, bool);

    fn order(lane: &[Member], budget: usize, pick: usize) -> Vec<Member> {
        lanes::order_offers(
            lane.to_vec(),
            |member| member.1,
            |member| member.0,
            budget,
            pick,
        )
    }

    /// No offer goes to a browser while a native is left out, and the offers are no more than the budget.
    #[test]
    fn the_natives_come_first_and_the_budget_cuts_the_browsers() {
        let lane = [(5, true), (1, false), (4, true), (2, false), (3, true)];
        for budget in 0..=lane.len() + 1 {
            for pick in 0..7 {
                let offered = order(&lane, budget, pick);
                assert!(offered.len() <= budget, "no more offers than the budget");
                let natives_in_lane = lane.iter().filter(|member| !member.1).count();
                let natives_offered = offered.iter().filter(|member| !member.1).count();
                assert_eq!(
                    natives_offered,
                    natives_in_lane.min(budget),
                    "a browser is offered only when every native is"
                );
                assert!(
                    offered.windows(2).all(|pair| !pair[0].1 || pair[1].1),
                    "a browser is never followed by a native"
                );
            }
        }
    }
}
