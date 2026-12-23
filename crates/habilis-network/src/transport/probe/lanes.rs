//! The lane offers of the probe.

use std::collections::BTreeMap;

use super::{grafts, regraft};
use crate::util::tuning;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::transport::{SignalAdmission, webrtc};

/// The members of `lane` that a pass offers a session to: at most
/// [`LANE_OFFERS_IN_FLIGHT`](crate::util::tuning::LANE_OFFERS_IN_FLIGHT) less the rounds in flight of
/// `admission`. A member that this node cannot offer to now takes no place, see [`SignalAdmission::can_offer`].
/// A member whose last round failed comes after each other member: a member that is gone fails again, after up to
/// 45 s, and it must not hold a place that a member with no failed round can take. In each half the natives come
/// before the browsers, and each group is ordered by id, as in `next_fill`, from a random start, so that the members
/// of a mesh do not all offer to the same few. The others are left as they are: no mark, no want.
pub(crate) fn plan_lane_offers(
    admission: &SignalAdmission,
    mut lane: Vec<iroh::EndpointAddr>,
) -> Vec<iroh::EndpointAddr> {
    lane.retain(|address| admission.can_offer(address.id));
    order_offers(
        lane,
        |address| {
            let failed = admission.has_failed_round(&address.id);
            (failed, webrtc::lane_needs::needs_webrtc_lane(address))
        },
        |address| address.id,
        tuning::LANE_OFFERS_IN_FLIGHT.saturating_sub(admission.in_flight()),
        lane_pick(),
    )
}

/// The first `budget` members of `lane` in the order of an offer: the groups in the order of `group_of`, and each
/// group ordered by `id_of` and rotated by `pick`.
fn order_offers<Member, Group: Ord, Rank: Ord>(
    lane: Vec<Member>,
    group_of: impl Fn(&Member) -> Group,
    id_of: impl Fn(&Member) -> Rank,
    budget: usize,
    pick: usize,
) -> Vec<Member> {
    let mut groups: BTreeMap<Group, Vec<Member>> = BTreeMap::new();
    for member in lane {
        groups.entry(group_of(&member)).or_default().push(member);
    }
    let mut ordered = Vec::new();
    for mut group in groups.into_values() {
        group.sort_unstable_by_key(|member| id_of(member));
        if let Some(start) = pick.checked_rem(group.len()) {
            group.rotate_left(start);
        }
        ordered.append(&mut group);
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
pub(crate) fn is_lane_offer(
    state: &EventLoopState,
    context: &HandlerCtx<'_>,
    address: &iroh::EndpointAddr,
) -> bool {
    (webrtc::lane_needs::needs_webrtc_lane(address)
        || webrtc::lane_needs::needs_webrtc_lane(&context.endpoint.addr()))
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
    if grafts::ensure_direct(state, context, address.id, &address) {
        grafts::graft_proven(state, context, address.id).await;
    }
}

/// Offer a session to the lane members that a pass left out, as far as the rounds in flight
/// allow. The event loop calls this when a round ends, whatever its end (see
/// [`SignalAdmission::slot_freed`](crate::transport::admission::SignalAdmission::slot_freed)), so that the
/// next members do not wait for the alive tick. A member whose round failed rests
/// for [`FAILED_ROUND_RETRY`](crate::util::tuning::FAILED_ROUND_RETRY) first, and the end of the rest
/// calls this again. The members are not served in a fair order: the random start spreads the load,
/// and nothing more is promised.
pub(crate) async fn top_up_lane_offers(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    if state.relay_transport.relay_allowed() || state.webrtc.is_none() {
        return;
    }
    let offerable = |address: &iroh::EndpointAddr| {
        is_lane_offer(state, context, address) && !state.webrtc_admission.is_resting(&address.id)
    };
    let lane: Vec<_> =
        regraft::retry_candidates(state, context.rendezvous_id, context.max_connections, false)
            .into_iter()
            .filter(offerable)
            .collect();
    for address in plan_lane_offers(&state.webrtc_admission, lane) {
        retry_one(state, context, address, false).await;
    }
}

#[cfg(test)]
mod tests {
    use super as lanes;
    use crate::testing;
    use crate::transport::SignalAdmission;
    use crate::util::tuning::LANE_OFFERS_IN_FLIGHT;

    /// **A member whose last round failed takes no place that another member can take.** A round with a member that
    /// is gone lasts up to 45 s. When the failed members and the others drew lots, the members that are gone took the
    /// places again and again.
    #[test]
    fn a_member_whose_last_round_failed_is_offered_after_the_others() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
            let member = |seed: u8| {
                let id = testing::endpoint_id(seed);
                iroh::EndpointAddr::new(id).with_relay_url(relay.clone())
            };
            let admission = SignalAdmission::new(64);
            let fresh = LANE_OFFERS_IN_FLIGHT - 1;
            let gone: Vec<iroh::EndpointAddr> = (1..=20).map(member).collect();
            let others: Vec<iroh::EndpointAddr> = (30..40).map(member).take(fresh).collect();
            for address in &gone {
                admission.note_round_failed(address.id);
            }
            for run in 0..20 {
                let lane: Vec<iroh::EndpointAddr> = gone.iter().chain(&others).cloned().collect();
                let offered = lanes::plan_lane_offers(&admission, lane);
                let served = others.iter().filter(|other| offered.contains(other));
                assert_eq!(served.count(), fresh, "run {run}: {offered:?}");
                assert_eq!(
                    offered.len(),
                    LANE_OFFERS_IN_FLIGHT,
                    "run {run}: a place that is left goes to a member whose round failed"
                );
            }
        });
    }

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
