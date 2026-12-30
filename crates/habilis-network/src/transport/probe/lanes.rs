//! The lane offers of the probe.

use std::collections::BTreeMap;

use super::{grafts, regraft};
use crate::util::clock::Instant;
use crate::util::tuning;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::{DirectState, EventLoopState};
use crate::transport::{SignalAdmission, webrtc};

/// The members of `lane` that a pass offers a session to: at most
/// [`LANE_OFFERS_IN_FLIGHT`](crate::util::tuning::LANE_OFFERS_IN_FLIGHT) less the rounds in flight of
/// `admission`. A member that this node cannot offer to now takes no place, see [`SignalAdmission::can_offer`], and
/// so does a member that gave no address yet.
/// The member whose last round ended first goes first, and a member that no round was tried with goes before each other
/// one, natives and browsers alike. So a member waits for 1 turn of the others at most, and a rule
/// that puts a group of members first gives no such bound. The members with no round are ordered by id, as in
/// `next_fill`, from a random start, so that the members of a mesh do not all offer to the same few. The others are
/// left as they are: no want.
pub(crate) fn plan_lane_offers(
    admission: &SignalAdmission,
    mut lane: Vec<iroh::EndpointAddr>,
) -> Vec<iroh::EndpointAddr> {
    lane.retain(|address| !address.is_empty() && admission.can_offer(address.id));
    order_offers(
        lane,
        |address| admission.last_round_end(&address.id),
        |address| address.id,
        tuning::LANE_OFFERS_IN_FLIGHT.saturating_sub(admission.in_flight()),
        lane_pick(),
    )
}

/// The members that need no offered session, in the order of a retry pass. A probe takes a unit of the ceiling, and a
/// pass can have fewer units than members. So a member whose last probe saw no direct path comes after each other
/// member, and the pass starts at a random member: in the order of the ids, members that are gone took every unit in
/// each pass, and the nodes of a mesh all dialed the same few.
pub(super) fn order_retries(
    state: &EventLoopState,
    members: Vec<iroh::EndpointAddr>,
) -> Vec<iroh::EndpointAddr> {
    order_offers(
        members,
        |address| state.direct.get(&address.id) == Some(&DirectState::RelayOnly),
        |address| address.id,
        usize::MAX,
        lane_pick(),
    )
}

/// The first `budget` members of `lane` in the order of an offer: the groups in the order of `group_of`, and each
/// group ordered by `id_of` and rotated by `pick`.
pub(crate) fn order_offers<Member, Group: Ord, Rank: Ord>(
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
pub(crate) fn lane_pick() -> usize {
    let start: u32 = rand::random();
    usize::try_from(start).unwrap_or_default()
}

/// The candidates of a retry pass that need an offered session: a lane pair, and no session yet.
pub(crate) fn is_lane_offer(state: &EventLoopState, address: &iroh::EndpointAddr) -> bool {
    webrtc::session_policy::pair_needs_lane(address, state.local_udp_transport)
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

/// Offer a session to the rendezvous if it has no link, and to the lane members that a pass left out, as far as the
/// rounds in flight allow. The event loop calls this when a round or a session ends, whatever its end (see
/// [`SignalAdmission::slot_freed`](crate::transport::admission::SignalAdmission::slot_freed)), so that the
/// next members do not wait for the alive tick. A peer whose round failed rests
/// first, from [`FAILED_ROUND_RETRY`](crate::util::tuning::FAILED_ROUND_RETRY) and twice as long after each
/// further failure in a row, and the end of the rest calls this again.
///
/// The events that start an offer, each one at once and inside the limits of the admission table. The alive tick and
/// the heal tick are the safety net: the census field `idle_tick_offers` counts what they still start.
///
/// The end of a session or of a round makes no need. It lets this pass read the need again, and the need is a gossip
/// link: a node that has all its links offers to nobody, and a member that refused the link is left alone.
///
/// 1. A new or changed `PeerInfo` of a member.
/// 2. A round ended, or the rest of a member or of the rendezvous: this function.
/// 3. A session with a member or with the rendezvous ended: this function. It can free a place for another member.
/// 4. A member closed a gossip link as relay-only ([`on_relay_refused`](super::on_relay_refused)): this function.
/// 5. A linked member whose pair reads as the relay lost its gossip link (`on_link_loss`).
/// 6. A pair lost its last direct path (`on_pair_moved`, `on_path_change`).
/// 7. A frame waits for a member with no direct path (`want_lane_session`).
/// 8. The gossip link to the rendezvous ended (`offer_rendezvous_off_tick`).
/// 9. The linked rendezvous lost its last direct path (`offer_rendezvous_on_path_loss`).
/// 10. A node claimed the rendezvous (`offer_to_the_new_holder`).
pub(crate) async fn top_up_lane_offers(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    if state.relay_transport.relay_allowed() || state.webrtc.is_none() {
        return;
    }
    let now = Instant::now();
    state.webrtc_admission.note_ended_sessions(now);
    if !state.webrtc_admission.is_resting(&context.rendezvous_id) {
        webrtc::rendezvous::offer_rendezvous_on_retry(state, context);
    }
    let offerable = |address: &iroh::EndpointAddr| {
        is_lane_offer(state, address) && !state.webrtc_admission.is_resting(&address.id)
    };
    let lane: Vec<_> =
        regraft::offer_candidates(state, context.rendezvous_id, context.max_connections, now)
            .into_iter()
            .filter(offerable)
            .collect();
    for address in plan_lane_offers(&state.webrtc_admission, lane) {
        retry_one(state, context, address, false).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashSet, VecDeque};
    use std::time::Duration;
    use std::{net, slice};

    use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};
    use tokio::time;

    use super as lanes;
    use crate::daemon::state::EventLoopState;
    use crate::testing;
    use crate::transport::SignalAdmission;
    use crate::transport::admission::AdmissionGuard;
    use crate::transport::ceiling::DialReason;
    use crate::util::clock::Instant;
    use crate::util::tuning::{self, LANE_OFFERS_IN_FLIGHT};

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

    /// **A member that gave no address takes no place.** A round has nothing to dial there, and the next frame of the
    /// member with an address starts one at once.
    #[test]
    fn a_member_with_no_address_takes_no_place() {
        let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
        let with_address = testing::endpoint_id(40);
        let dialable = iroh::EndpointAddr::new(with_address).with_relay_url(relay);
        let mut lane: Vec<iroh::EndpointAddr> = (1..=20)
            .map(testing::endpoint_id)
            .map(iroh::EndpointAddr::new)
            .collect();
        lane.push(dialable.clone());
        let offered = lanes::plan_lane_offers(&SignalAdmission::new(64), lane);
        assert_eq!(
            offered,
            [dialable],
            "the places go to members with an address"
        );
    }

    /// **Each member gets 1 round in each turn.** 32 natives and 1 browser, and no round makes a session: the browser has
    /// its turn as each native has.
    #[test]
    fn a_member_waits_for_1_turn_of_the_others_at_most() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
            let member = |seed: u8| {
                let id = testing::endpoint_id(seed);
                iroh::EndpointAddr::new(id).with_relay_url(relay.clone())
            };
            let native = |seed: u8| {
                let ip = net::SocketAddr::from(([192, 0, 2, seed], 4000));
                member(seed).with_ip_addr(ip)
            };
            let mut lane: Vec<iroh::EndpointAddr> = (1..=32).map(native).collect();
            lane.push(member(40));
            let hub = WebRtcHandle::new(WebRtcTransport::new(testing::endpoint_id(0)));
            let admission = SignalAdmission::new(64);
            let mut running = VecDeque::new();
            let mut offered = Vec::new();
            while offered.len() < lane.len() * 4 {
                if let Some(round) = running.pop_front() {
                    AdmissionGuard::note_failed(&round);
                }
                for address in lanes::plan_lane_offers(&admission, lane.clone()) {
                    let round = admission.try_admit_offer(address.id, &hub);
                    running.push_back(round.expect("a round starts"));
                    offered.push(address.id);
                }
            }
            for (number, turn) in offered.chunks_exact(lane.len()).enumerate() {
                let served: HashSet<&iroh::EndpointId> = turn.iter().collect();
                assert_eq!(
                    served.len(),
                    lane.len(),
                    "members with a round in turn {number}"
                );
            }
        });
    }

    /// What happens to the node.
    type Event = fn(&mut EventLoopState);

    /// **An event that ends the waits gives no member another place.** An outage and another IP address of the node end
    /// what the rounds said. They are no round, so the order stays.
    #[test]
    fn an_outage_and_another_address_leave_the_order_as_it_is() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut state = testing::fresh_state();
            let failed = [7, 3, 5].map(testing::endpoint_id);
            for member in failed {
                state.webrtc_admission.note_round_failed(member);
            }
            let events: [(&str, Event); 3] = [
                ("no event", |_| {}),
                ("another address", |node| {
                    node.webrtc_admission.note_network_changed();
                }),
                ("an outage", EventLoopState::note_outage),
            ];
            for (what, event) in events {
                event(&mut state);
                let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
                let member = |id| iroh::EndpointAddr::new(id).with_relay_url(relay.clone());
                let lane = failed.map(member).to_vec();
                let offers = lanes::plan_lane_offers(&state.webrtc_admission, lane);
                let order: Vec<iroh::EndpointId> = offers.iter().map(|offer| offer.id).collect();
                assert_eq!(order, failed, "the order after {what}");
            }
        });
    }

    /// The offers of a node to `members` whose rounds all fail after `round`, on a paused clock: the pass of the alive
    /// tick, and one more each time the table wakes the loop.
    struct Fault {
        members: u8,
        round: Duration,
        /// When a round can succeed again, and the run ends after the first one that does or after this window.
        ends_after: Duration,
        /// What the end of the fault tells the table.
        end: fn(&SignalAdmission),
    }

    impl Fault {
        /// How many rounds the node started before the end of the fault, and how long after it the first good round
        /// started.
        async fn run(self) -> (usize, Duration) {
            time::pause();
            let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
            let lane: Vec<iroh::EndpointAddr> = (1..=self.members)
                .map(|seed| {
                    iroh::EndpointAddr::new(testing::endpoint_id(seed))
                        .with_relay_url(relay.clone())
                })
                .collect();
            let hub = WebRtcHandle::new(WebRtcTransport::new(testing::endpoint_id(0)));
            let admission = SignalAdmission::new(128);
            let round_ended = admission.slot_freed();
            let mut alive = time::interval(tuning::ALIVE_INTERVAL);
            let started = time::Instant::now();
            let fault_ends = time::sleep(self.ends_after);
            tokio::pin!(fault_ends);
            let mut rounds = 0;
            loop {
                let ended = started.elapsed() >= self.ends_after;
                let pass_of_the_tick = tokio::select! {
                    () = &mut fault_ends, if !ended => {
                        (self.end)(&admission);
                        continue;
                    }
                    _ = alive.tick() => true,
                    () = round_ended.notified() => false,
                };
                let offerable = lane
                    .iter()
                    .filter(|address| pass_of_the_tick || !admission.is_resting(&address.id));
                for address in lanes::plan_lane_offers(&admission, offerable.cloned().collect()) {
                    let guard = admission.try_admit_offer(address.id, &hub);
                    let guard =
                        guard.expect("the planner picks a member that a round can start with");
                    if started.elapsed() >= self.ends_after {
                        return (rounds, started.elapsed().saturating_sub(self.ends_after));
                    }
                    rounds += 1;
                    let round = self.round;
                    tokio::spawn(async move {
                        time::sleep(round).await;
                        guard.note_failed();
                    });
                }
            }
        }
    }

    /// The run of [`Fault::run`] on its own runtime.
    fn run_fault(fault: Fault) -> (usize, Duration) {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), fault.run())
    }

    /// **A member that never connects is offered fewer and fewer rounds.** The wait after a failed round did not grow,
    /// so a node behind a NAT that never opens started a round each second, with no end: 475 in 10 minutes. What is
    /// left is one round for each longest wait, one for each alive tick, and 5 at most for the short waits before the
    /// longest one.
    #[test]
    fn a_member_that_never_connects_is_offered_fewer_and_fewer_rounds() {
        let window = Duration::from_mins(10);
        let one_each = |wait: Duration| window.as_secs() / wait.as_secs();
        let most = one_each(tuning::FAILED_ROUND_RETRY_MAX) + one_each(tuning::ALIVE_INTERVAL) + 5;
        let (rounds, _) = run_fault(Fault {
            members: 1,
            round: Duration::from_millis(300),
            ends_after: window,
            end: |_| {},
        });
        let most = usize::try_from(most).expect("a small count");
        assert!(
            rounds <= most,
            "rounds in 10 minutes: {rounds}, at most {most}"
        );
    }

    /// **A change of the network ends each wait after a failed round.** A pair whose fault lasted for minutes is offered
    /// at once when this node finds an outage or gets another IP address, and not after the rest of a long wait.
    #[test]
    fn a_change_of_the_network_ends_the_wait_after_a_failed_round() {
        for seconds in [5, 40, 70, 300] {
            let (_, waited) = run_fault(Fault {
                members: 1,
                round: Duration::from_millis(300),
                ends_after: Duration::from_secs(seconds),
                end: SignalAdmission::note_network_changed,
            });
            assert!(
                waited <= Duration::from_millis(300),
                "the fault of {seconds} s ended, and the next round started {waited:?} later"
            );
        }
    }

    fn relayed_member() -> iroh::EndpointAddr {
        let relay: iroh::RelayUrl = "https://relay.invalid".parse().expect("relay url");
        iroh::EndpointAddr::new(testing::endpoint_id(1)).with_relay_url(relay)
    }

    /// The seconds of the offers in `window` to a member whose sessions end at once, each time.
    async fn offers_of_short_sessions(window: Duration) -> Vec<u64> {
        time::pause();
        let member = relayed_member();
        let hub = WebRtcHandle::new(WebRtcTransport::new(testing::endpoint_id(0)));
        let admission = SignalAdmission::new(128);
        let round_ended = admission.slot_freed();
        let started = time::Instant::now();
        let mut offers = Vec::new();
        // A node with no wait offers with no end in no time.
        while started.elapsed() < window && offers.len() < 100 {
            admission.note_ended_sessions(Instant::now());
            if admission.is_resting(&member.id) {
                let _ = time::timeout(window, round_ended.notified()).await;
                continue;
            }
            for address in lanes::plan_lane_offers(&admission, vec![member.clone()]) {
                offers.push(started.elapsed().as_secs());
                let round = admission.try_admit_offer(address.id, &hub);
                let round = round.expect("the planner picks a member that a round can start with");
                assert!(round.note_session_for(DialReason::Unprompted), "it is ours");
            }
        }
        offers
    }

    /// **A session that ends at once each time is offered as rarely as a round that fails.** The attach alone says
    /// nothing, so the wait grows with each short session in a row.
    #[test]
    fn a_member_whose_sessions_end_at_once_is_offered_fewer_and_fewer() {
        let offers = ::habilis_network_test_tracing::run(
            ::habilis_network_test_tracing::init(),
            offers_of_short_sessions(Duration::from_secs(60)),
        );
        assert_eq!(
            offers,
            [0, 1, 3, 7, 15, 30, 45],
            "the seconds of the offers in 1 minute"
        );
    }

    /// **A session that lived is offered again at once.** Its end says nothing about the paths of the pair.
    #[test]
    fn a_member_whose_session_lived_is_offered_at_once_after_each_end() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let member = relayed_member();
            let hub = WebRtcHandle::new(WebRtcTransport::new(testing::endpoint_id(0)));
            let admission = SignalAdmission::new(128);
            for sessions in 0..4 {
                assert!(
                    !admission.is_resting(&member.id),
                    "the member rests after {sessions} sessions that lived"
                );
                assert_eq!(
                    lanes::plan_lane_offers(&admission, vec![member.clone()]),
                    slice::from_ref(&member),
                    "the offers after {sessions} sessions that lived"
                );
                let round = admission.try_admit_offer(member.id, &hub);
                let round = round.expect("the round starts");
                assert!(round.note_session_for(DialReason::Unprompted), "it is ours");
                admission.note_ended_sessions(Instant::now() + tuning::SESSION_LIVED_AFTER);
            }
        });
    }

    /// A member of a test lane: its id and whether it is in the last group.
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

    /// No member of the last group is offered while one of the first is left out, and the offers are no more than the
    /// budget.
    #[test]
    fn the_first_group_comes_first_and_the_budget_cuts_the_last() {
        let lane = [(5, true), (1, false), (4, true), (2, false), (3, true)];
        for budget in 0..=lane.len() + 1 {
            for pick in 0..7 {
                let offered = order(&lane, budget, pick);
                assert!(offered.len() <= budget, "no more offers than the budget");
                let first_in_lane = lane.iter().filter(|member| !member.1).count();
                let first_offered = offered.iter().filter(|member| !member.1).count();
                assert_eq!(
                    first_offered,
                    first_in_lane.min(budget),
                    "the last group is offered only when all of the first is"
                );
                assert!(
                    offered.windows(2).all(|pair| !pair[0].1 || pair[1].1),
                    "the last group is never followed by the first"
                );
            }
        }
    }
}
