use iroh::EndpointAddr;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::lookup::LanEvent;
use crate::util::clock::Instant;

use crate::lookup;
mod lan_grafts;

pub(crate) use lan_grafts::LanGrafts;

/// Act on what the LAN says about a member of this mesh: ask it to be a neighbor, before any
/// beacon is claimed.
pub(crate) async fn on_lan_event(
    event: LanEvent,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    match event {
        LanEvent::Seen(address) => {
            let linked = state.linked_endpoints.contains(&address.id);
            if !linked {
                state.note_second_group_sign(Instant::now());
            }
            if state.lan_grafts.plan(&address, linked, Instant::now()) {
                ask(address, state, context).await;
            }
        }
        LanEvent::Gone(id) => state.lan_grafts.forget(&id),
    }
}

/// Ask the members that the LAN showed and that have no link, once their wait is over: a request can
/// fail, and a link can be lost. The LAN does not repeat a record that did not change, so no event
/// comes for them.
pub(crate) async fn ask_unlinked_again(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    for address in state.lan_grafts.records() {
        let linked = state.linked_endpoints.contains(&address.id);
        if state.lan_grafts.plan(&address, linked, Instant::now()) {
            ask(address, state, context).await;
        }
    }
}

/// Ask one member of the LAN to be a neighbor. An error only logs: the record stays, and the
/// member is asked again when its wait is over.
async fn ask(address: EndpointAddr, state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    let peer = address.id;
    lookup::add_peer_addr(&state.address_book, address);
    if let Err(error) = context.sender.neighbor_peers(vec![peer]).await {
        tracing::warn!(
            target: "habilis_network::lookup",
            %error,
            peer = %peer.fmt_short(),
            "lan: the request to a member to be a neighbor failed"
        );
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "host")]
    use crate::daemon::state::RendezvousFlag;
    use std::net::SocketAddr;
    use std::time::Duration;

    use iroh::{EndpointAddr, SecretKey};

    use super::LanGrafts;
    use super::lan_grafts::{GRAFT_WINDOW, MAX_LAN_GRAFTS_PER_MINUTE, RETRY_FIRST, RETRY_STEADY};
    use crate::testing;
    use crate::util::clock::Instant;

    fn member(seed: u8) -> EndpointAddr {
        EndpointAddr::new(SecretKey::from_bytes(&[seed; 32]).public())
    }

    #[test]
    fn a_member_is_asked_once_for_one_record() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        assert!(
            grafts.plan(&address, false, now),
            "a member is asked for a record the first time"
        );
        assert!(
            !grafts.plan(&address, false, now),
            "a member is not asked again for the same record at once"
        );
    }

    #[test]
    fn a_changed_record_is_asked_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        assert!(
            grafts.plan(&address, false, now),
            "a changed record is asked for again"
        );
        let moved = address.with_ip_addr("192.0.2.1:4000".parse().expect("an address"));
        assert!(
            grafts.plan(&moved, false, now),
            "a moved record is asked for again"
        );
    }

    /// A member whose record alternates between two addresses is a changed record on every sighting. It must
    /// not take every request of the minute: another member of the LAN is still asked.
    #[test]
    fn a_member_whose_record_alternates_does_not_starve_the_others() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let flapper = member(1);
        let other_port: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
        let moved = flapper.clone().with_ip_addr(other_port);
        for sighting in 0..MAX_LAN_GRAFTS_PER_MINUTE {
            let record = if sighting % 2 == 0 { &flapper } else { &moved };
            grafts.plan(record, false, now);
        }

        assert!(
            grafts.plan(&member(2), false, now),
            "the alternating record took every request of the minute"
        );
    }

    #[test]
    fn a_linked_member_is_not_asked() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        assert!(
            !grafts.plan(&member(1), true, Instant::now()),
            "a linked member is not asked"
        );
    }

    #[test]
    fn a_member_that_left_is_asked_again_when_it_returns() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        assert!(
            grafts.plan(&address, false, now),
            "a member that left is asked again when it returns"
        );
        grafts.forget(&address.id);
        assert!(
            grafts.plan(&address, false, now),
            "the returning member is asked again"
        );
    }

    #[test]
    fn a_member_that_is_still_not_a_neighbor_is_asked_again_after_a_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        assert!(
            grafts.plan(&address, false, now),
            "a member still not a neighbor is asked again after a wait"
        );
        assert!(
            !grafts.plan(
                &address,
                false,
                now + RETRY_FIRST.saturating_sub(Duration::from_secs(1))
            ),
            "the wait is not over"
        );
        assert!(
            grafts.plan(&address, false, now + RETRY_FIRST),
            "the request may have been refused or lost, and the record will not change again"
        );
    }

    #[test]
    fn the_wait_between_two_requests_grows_to_a_steady_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        assert!(
            grafts.plan(&address, false, now),
            "the first request goes out at once"
        );
        let second = now + RETRY_FIRST;
        assert!(
            grafts.plan(&address, false, second),
            "the second request goes out at its wait"
        );
        assert!(
            !grafts.plan(&address, false, second + RETRY_FIRST),
            "after the first wait the steady one holds"
        );
        assert!(
            grafts.plan(&address, false, second + RETRY_STEADY),
            "the request after the wait is steady"
        );
    }

    /// The members that the tick asks at `now`, when `linked` says whether each one is a neighbor.
    fn asked_at_a_tick(grafts: &mut LanGrafts, linked: bool, now: Instant) -> Vec<EndpointAddr> {
        let records = grafts.records();
        records
            .into_iter()
            .filter(|address| grafts.plan(address, linked, now))
            .collect()
    }

    /// **A member that the LAN showed and that has no link is asked again**, whether or not it had a
    /// link when the LAN showed it first.
    #[test]
    fn a_member_first_seen_with_a_link_is_asked_after_the_link_is_lost() {
        let _guard = ::habilis_network_test_tracing::init();
        for linked_at_first in [false, true] {
            let mut grafts = LanGrafts::default();
            let now = Instant::now();
            let address = member(1);
            assert_eq!(
                grafts.plan(&address, linked_at_first, now),
                !linked_at_first,
                "a member is asked at its first sighting when it has no link"
            );
            let later = now + Duration::from_mins(10);

            let asked = asked_at_a_tick(&mut grafts, false, later);

            assert_eq!(
                asked,
                [address],
                "linked at the first sighting {linked_at_first}: the member is forgotten"
            );
        }
    }

    /// Control: the tick asks no member that has a link.
    #[test]
    fn control_a_tick_asks_no_member_that_is_linked() {
        let _guard = ::habilis_network_test_tracing::init();
        for linked_at_first in [false, true] {
            let mut grafts = LanGrafts::default();
            let now = Instant::now();
            grafts.plan(&member(1), linked_at_first, now);

            let asked = asked_at_a_tick(&mut grafts, true, now + Duration::from_mins(10));

            assert_eq!(asked, [], "a linked member was asked");
        }
    }

    /// **The record of a member that left goes with it.**
    #[test]
    fn a_member_that_left_is_not_asked_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let now = Instant::now();
        let address = member(1);
        assert!(
            state.lan_grafts.plan(&address, false, now),
            "the member is asked at its first sighting"
        );

        state.clear_departed_reconnect_state(address.id);

        let asked = asked_at_a_tick(&mut state.lan_grafts, false, now + Duration::from_mins(10));
        assert_eq!(asked, [], "a member that left is asked again");
    }

    /// A linked member whose record changed is asked at its new address after the link is lost.
    #[test]
    fn a_member_that_moved_while_it_was_linked_is_asked_at_its_new_address() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        let new_port: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
        let moved = address.clone().with_ip_addr(new_port);
        grafts.plan(&address, true, now);
        grafts.plan(&moved, true, now);

        let asked = asked_at_a_tick(&mut grafts, false, now + RETRY_FIRST);

        assert_eq!(asked, [moved], "the member is asked at the address it left");
    }

    #[test]
    fn a_member_that_is_a_neighbor_is_not_asked_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let address = member(1);
        assert!(
            grafts.plan(&address, false, now),
            "the first request for a neighbor member goes out"
        );
        assert!(
            !grafts.plan(&address, true, now + RETRY_FIRST),
            "a neighbor member is not asked again after the first wait"
        );
    }

    #[test]
    fn a_request_that_is_asked_again_counts_against_the_cap() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let first = member(1);
        assert!(
            grafts.plan(&first, false, now),
            "the first request counts against the cap"
        );
        let later = now + RETRY_FIRST;
        for seed in 0..MAX_LAN_GRAFTS_PER_MINUTE {
            let seed = u8::try_from(seed).expect("a small count");
            assert!(
                grafts.plan(&member(100 + seed), false, later),
                "a second member's request is allowed under the cap"
            );
        }
        assert!(
            !grafts.plan(&first, false, later),
            "the cap of the minute is spent, so the second request waits"
        );
    }

    /// A request that returned an error is asked again once its wait is over. The error only
    /// logs: the record stays, and the tick of the heal arm asks the member again.
    #[cfg(all(feature = "host", feature = "multihop"))]
    #[test]
    fn a_request_that_returned_an_error_is_asked_again_after_the_wait() {
        use crate::testing::LogCapture;

        LogCapture::run(tracing::Level::WARN, |logs| async move {
            use crate::lookup::LanEvent;
            use crate::testing::LaneNode;

            const FAILED: &str = "the request to a member to be a neighbor failed";
            let node = LaneNode::start().await;
            node.stop_gossip().await;
            let context = node.context();
            let mut state = node.state();
            let address = member(1);

            super::on_lan_event(LanEvent::Seen(address.clone()), &mut state, &context).await;
            assert_eq!(
                logs.text().matches(FAILED).count(),
                1,
                "the first request returned an error"
            );

            super::ask_unlinked_again(&mut state, &context).await;
            assert_eq!(
                logs.text().matches(FAILED).count(),
                1,
                "the wait is not over, so nothing is asked"
            );

            let record = state
                .lan_grafts
                .records
                .get_mut(&address.id)
                .expect("the record stays after an error");
            record.at = record
                .at
                .checked_sub(RETRY_FIRST)
                .expect("an instant that is earlier");
            super::ask_unlinked_again(&mut state, &context).await;
            assert_eq!(
                logs.text().matches(FAILED).count(),
                2,
                "the member is asked again once its wait is over"
            );
        });
    }

    /// A member of this mesh that the LAN names and that is not a neighbor is a sign that
    /// another group of the mesh may exist: the re-check of a holder comes back to its fast base.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_is_not_a_neighbor_is_a_sign_of_a_second_group() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::lookup::LanEvent;
            use crate::testing::LaneNode;

            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            state
                .rendezvous_flags
                .insert(RendezvousFlag::HostsRendezvous);
            let far = Instant::now() + Duration::from_hours(1);
            state.next_holder_probe = Some(far);

            super::on_lan_event(LanEvent::Seen(member(1)), &mut state, &context).await;

            assert!(
                state.next_holder_probe.is_some_and(|next| next < far),
                "the ask came back from an hour out"
            );
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_is_a_neighbor_is_no_sign() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::lookup::LanEvent;
            use crate::testing::LaneNode;

            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            state
                .rendezvous_flags
                .insert(RendezvousFlag::HostsRendezvous);
            let far = Instant::now() + Duration::from_hours(1);
            state.next_holder_probe = Some(far);
            let address = member(1);
            state.linked_endpoints.insert(address.id);

            super::on_lan_event(LanEvent::Seen(address), &mut state, &context).await;

            assert_eq!(
                state.next_holder_probe,
                Some(far),
                "the lan neighbor leaves the ask time at its far value"
            );
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    #[test]
    fn the_requests_of_one_minute_are_capped() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        for seed in 0..MAX_LAN_GRAFTS_PER_MINUTE {
            let seed = u8::try_from(seed).expect("a small count");
            assert!(
                grafts.plan(&member(seed), false, now),
                "the first requests of one minute are allowed"
            );
        }
        assert!(
            !grafts.plan(&member(200), false, now),
            "requests beyond the cap of one minute are refused"
        );
        assert!(
            grafts.plan(
                &member(200),
                false,
                now + GRAFT_WINDOW + Duration::from_secs(1)
            ),
            "the window frees the cap"
        );
    }
}
