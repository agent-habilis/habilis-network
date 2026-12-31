use std::collections::BTreeSet;

use iroh::{EndpointAddr, EndpointId, TransportAddr};

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::lookup::LanEvent;
use crate::util::clock::Instant;

use crate::lookup;
mod lan_contact;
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
            if may_take_back(address.id, state) {
                let withdrawn = state.lan_grafts.take_withdrawn(&address);
                take_back(address.id, &withdrawn, state);
            }
            let linked = state.linked_endpoints.contains(&address.id);
            if !linked {
                state.note_second_group_sign(Instant::now());
            }
            if state.lan_grafts.plan(&address, linked, Instant::now()) {
                ask(address, state, context).await;
            }
        }
        LanEvent::Gone(id) => {
            let written = state.lan_grafts.forget(&id);
            if may_take_back(id, state) {
                take_back(id, &written, state);
            }
        }
    }
}

/// Whether the addresses of `peer` can leave the book when the LAN does not give them any more. A member that has a name
/// or a link keeps its entry: it goes with the name, or in the sweep after the link ends.
fn may_take_back(peer: EndpointId, state: &EventLoopState) -> bool {
    !state.linked_endpoints.contains(&peer) && !state.is_named(peer)
}

/// Take `written`, the addresses that only the LAN gave for `peer`, out of the book. An address that a session, a knock or
/// another source wrote stays, and so does every dial and connection of the member.
fn take_back(peer: EndpointId, written: &BTreeSet<TransportAddr>, state: &EventLoopState) {
    let Some(info) = state.address_book.get_endpoint_info(peer) else {
        return;
    };
    let mut kept = info.into_endpoint_addr();
    kept.addrs.retain(|address| !written.contains(address));
    if kept.addrs.is_empty() {
        state.address_book.remove_endpoint_info(peer);
    } else {
        state.address_book.set_endpoint_info(kept);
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
    let info = state.address_book.get_endpoint_info(peer);
    let held = info.map_or_default(|info| info.into_endpoint_addr().addrs);
    let new = address.addrs.difference(&held).cloned();
    state.lan_grafts.note_written(&peer, new);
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
    use crate::daemon::state::{DirectState, EventLoopState, RendezvousFlag};
    #[cfg(feature = "host")]
    use crate::gossip::event;
    #[cfg(feature = "host")]
    use crate::lifecycle::heartbeat;
    #[cfg(feature = "host")]
    use crate::lookup::{self, LanEvent};
    #[cfg(feature = "host")]
    use crate::testing::LaneNode;
    #[cfg(feature = "host")]
    use crate::transport::webrtc::web_rtc_signal_acceptor;
    use std::net::SocketAddr;
    use std::time::Duration;

    #[cfg(feature = "host")]
    use iroh::endpoint::presets;
    #[cfg(feature = "host")]
    use iroh::protocol::Router;
    use iroh::{EndpointAddr, SecretKey};
    #[cfg(feature = "host")]
    use iroh::{EndpointId, TransportAddr};
    #[cfg(feature = "host")]
    use iroh_gossip::{self, Event, Gossip, TopicId};
    #[cfg(feature = "host")]
    use n0_future::{StreamExt as _, time};

    use super::LanGrafts;
    use super::lan_contact::{RETRY_FIRST, RETRY_STEADY};
    use super::lan_grafts::{GRAFT_WINDOW, MAX_LAN_GRAFTS_PER_MINUTE};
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

    /// **The order of arrival does not decide who is asked.** The first 8 members of a burst take every
    /// request of the minute and never answer. The 4 others are asked at the first tick after it.
    #[test]
    fn the_members_that_found_no_place_in_a_minute_are_asked_in_the_next_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let burst: Vec<EndpointAddr> = (1..=12).map(member).collect();
        let asked_at_once: Vec<bool> = burst
            .iter()
            .map(|address| grafts.plan(address, false, now))
            .collect();
        let (stale, good) = burst.split_at(MAX_LAN_GRAFTS_PER_MINUTE);
        assert_eq!(
            asked_at_once,
            [vec![true; stale.len()], vec![false; good.len()]].concat(),
            "the minute has a place for the first 8 only"
        );

        let asked = asked_at_a_tick(&mut grafts, false, now + GRAFT_WINDOW);

        for address in good {
            assert!(asked.contains(address), "a member was never asked");
        }
        assert_eq!(
            asked.len(),
            MAX_LAN_GRAFTS_PER_MINUTE,
            "the cap of the minute"
        );
    }

    /// A tick with less room than members asks the ones that were never asked first: 6 of them, and then the 2 that
    /// were asked first of the 8 others.
    #[test]
    fn a_tick_asks_the_members_that_were_never_asked_first() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let start = Instant::now();
        let burst: Vec<EndpointAddr> = (1..=14).map(member).collect();
        let mut seen = start;
        for address in &burst {
            grafts.plan(address, false, seen);
            seen += Duration::from_secs(1);
        }

        let asked = asked_at_a_tick(&mut grafts, false, start + Duration::from_mins(3));

        let expected = [&burst[8..], &burst[..2]].concat();
        assert_eq!(asked, expected, "the order of a tick");
    }

    /// Members that never answer do not take the places of a minute again and again: each member of a
    /// large LAN is asked.
    #[test]
    fn each_member_of_a_large_lan_is_asked() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let start = Instant::now();
        let members: Vec<EndpointAddr> = (1..=60).map(member).collect();
        let mut asked = members.clone();
        asked.retain(|address| grafts.plan(address, false, start));
        for minute in 1..=7 {
            asked.extend(asked_at_a_tick(
                &mut grafts,
                false,
                start + GRAFT_WINDOW * minute,
            ));
        }

        let missed = members.iter().filter(|address| !asked.contains(address));
        assert_eq!(missed.count(), 0, "8 minutes have a place for 64 requests");
    }

    /// **A member that is gone leaves the list, also when it was never asked.** The end of its mDNS record is the only
    /// thing that bounds these records.
    #[test]
    fn a_member_that_found_no_place_and_is_gone_leaves_no_record() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let now = Instant::now();
        let first: Vec<EndpointAddr> = (1..=8).map(member).collect();
        for address in &first {
            assert!(grafts.plan(address, false, now), "a place in the minute");
        }
        let late = member(9);
        assert!(!grafts.plan(&late, false, now), "the minute is full");
        assert!(grafts.records().contains(&late), "it has a record");

        grafts.forget(&late.id);

        assert!(!grafts.records().contains(&late), "its record stays");
        let asked = asked_at_a_tick(&mut grafts, false, now + GRAFT_WINDOW);
        assert!(!asked.contains(&late), "a member that is gone is asked");
    }

    /// **No crowd takes a member off the list.** The LAN shows a record that did not change only 1 time, so a
    /// member that this node drops comes back only when its record ends. A member that was asked 1 time and then
    /// 1100 others: each of them is asked in its turn, and the member is asked again after them, in the same minute as
    /// the last of them or in the next one.
    #[test]
    fn a_member_that_was_asked_stays_on_the_list_in_a_crowd() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut grafts = LanGrafts::default();
        let start = Instant::now();
        let numbered = |number: usize| {
            let mut seed = [0; 32];
            seed[..8].copy_from_slice(&number.to_le_bytes());
            EndpointAddr::new(SecretKey::from_bytes(&seed).public())
        };
        let member = numbered(1);
        assert!(grafts.plan(&member, false, start), "the first request");
        let crowd: usize = 1100;
        let mut asked = 0;
        for number in 2..crowd + 2 {
            asked += usize::from(grafts.plan(&numbered(number), false, start));
        }
        assert_eq!(grafts.records().len(), crowd + 1, "each one has a record");

        let mut minute = 0;
        let mut is_asked_again = false;
        while asked < crowd {
            minute += 1;
            let now = start + GRAFT_WINDOW * minute;
            let batch = asked_at_a_tick(&mut grafts, false, now);
            assert!(!batch.is_empty(), "nobody is asked in minute {minute}");
            asked += batch.iter().filter(|address| **address != member).count();
            is_asked_again = batch.contains(&member);
            assert!(
                !is_asked_again || asked >= crowd,
                "it is asked again before {} others",
                crowd - asked
            );
        }
        let next = asked_at_a_tick(&mut grafts, false, start + GRAFT_WINDOW * (minute + 1));

        assert!(
            is_asked_again || next.contains(&member),
            "the member is not asked again"
        );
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

            state.lan_grafts.age_contact(&address.id, RETRY_FIRST);
            super::ask_unlinked_again(&mut state, &context).await;
            assert_eq!(
                logs.text().matches(FAILED).count(),
                2,
                "the member is asked again once its wait is over"
            );
        });
    }

    /// The addresses that the book holds for `id`.
    #[cfg(feature = "host")]
    fn booked(state: &EventLoopState, id: EndpointId) -> Vec<TransportAddr> {
        let Some(info) = state.address_book.get_endpoint_info(id) else {
            return Vec::new();
        };
        info.into_endpoint_addr().addrs.into_iter().collect()
    }

    /// A request writes the address of the member down. When the LAN reports the member gone, the address goes too:
    /// for a member that never said its name, nothing else would remove it. A named or linked member keeps it.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_is_gone_leaves_no_address() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let first: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let second: SocketAddr = "192.0.2.2:4000".parse().expect("an address");
            let [unknown, moved, named, linked] =
                [1, 2, 3, 4].map(|seed| member(seed).with_ip_addr(first));
            let everyone = [&unknown, &moved, &named, &linked];
            for address in everyone {
                super::on_lan_event(LanEvent::Seen(address.clone()), &mut state, &context).await;
            }
            assert_eq!(
                everyone.map(|address| booked(&state, address.id).len()),
                [1; 4],
                "each request writes its address down"
            );
            let elsewhere = member(2).with_ip_addr(second);
            super::on_lan_event(LanEvent::Seen(elsewhere), &mut state, &context).await;
            assert_eq!(
                booked(&state, moved.id),
                [TransportAddr::Ip(second)],
                "the book holds only the address where the member is now"
            );
            state
                .peer_endpoints
                .insert(testing::nick("carol"), named.clone());
            state.linked_endpoints.insert(linked.id);

            for address in everyone {
                super::on_lan_event(LanEvent::Gone(address.id), &mut state, &context).await;
            }
            assert_eq!(
                everyone.map(|address| booked(&state, address.id).len()),
                [0, 0, 1, 1],
                "the addresses of an unknown, a moved, a named and a linked member that are gone"
            );

            // The link of a member that never said its name ends: the sweep takes its address.
            state.unlink(linked.id);
            heartbeat::tick_sweep(&mut state, &event::SilentSink);
            assert_eq!(
                booked(&state, linked.id),
                [],
                "a member that is gone and lost its link leaves no address"
            );
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    /// An announcement names every address of the member. Only the ones that the next announcement does not name go,
    /// also when the minute has no request left, and none of a linked member.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_that_announces_other_addresses_keeps_the_ones_that_it_still_names() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let cable: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let wifi: SocketAddr = "[2001:db8::1]:4000".parse().expect("an address");
            let [on_cable, on_wifi] = [cable, wifi].map(|port| member(1).with_ip_addr(port));
            let on_both = on_cable.clone().with_ip_addr(wifi);
            let id = on_cable.id;
            super::on_lan_event(LanEvent::Seen(on_cable.clone()), &mut state, &context).await;
            for seed in 0..MAX_LAN_GRAFTS_PER_MINUTE {
                let other = member(100 + u8::try_from(seed).expect("a small count"));
                state.lan_grafts.plan(&other, false, Instant::now());
            }

            super::on_lan_event(LanEvent::Seen(on_both.clone()), &mut state, &context).await;
            assert_eq!(
                booked(&state, id),
                [TransportAddr::Ip(cable)],
                "the address that the member still names stays, with no request left"
            );
            lookup::add_peer_addr(&state.address_book, on_both.clone());
            super::on_lan_event(LanEvent::Seen(on_wifi), &mut state, &context).await;
            assert_eq!(
                booked(&state, id),
                [TransportAddr::Ip(wifi)],
                "only the address that the member does not name any more goes"
            );

            state.linked_endpoints.insert(id);
            super::on_lan_event(LanEvent::Seen(on_cable), &mut state, &context).await;
            assert_eq!(
                booked(&state, id),
                [TransportAddr::Ip(wifi)],
                "a linked member keeps the address of its link"
            );
            state.unlink(id);
            let records = state.lan_grafts.records();
            let record = records.iter().find(|address| address.id == id);
            super::ask(record.expect("a record").clone(), &mut state, &context).await;
            assert!(
                booked(&state, id).contains(&TransportAddr::Ip(cable)),
                "the request after the link has the address that the member announced last"
            );
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    /// The LAN takes back only what it wrote. A dial that is open, the address of a session and the pooled
    /// connection of the member are not its own.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_is_gone_keeps_its_open_dial_and_its_other_addresses() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let port: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let address = member(1).with_ip_addr(port);
            super::on_lan_event(LanEvent::Seen(address.clone()), &mut state, &context).await;
            web_rtc_signal_acceptor::register_session_addr(&state.address_book, address.id);
            state.direct.insert(address.id, DirectState::Pending);

            let other: SocketAddr = "192.0.2.2:4000".parse().expect("an address");
            let moved = member(1).with_ip_addr(other);
            super::on_lan_event(LanEvent::Seen(moved), &mut state, &context).await;
            assert_eq!(
                state.direct.get(&address.id),
                Some(&DirectState::Pending),
                "the dial of a member that moved is still open"
            );
            super::on_lan_event(LanEvent::Gone(address.id), &mut state, &context).await;

            let left = booked(&state, address.id);
            assert!(
                matches!(left.as_slice(), [TransportAddr::Custom(_)]),
                "only the address of the session stays: {left:?}"
            );
            assert_eq!(
                state.direct.get(&address.id),
                Some(&DirectState::Pending),
                "the dial of the member is still open"
            );
            assert_eq!(
                state.take_teardown_pending(),
                [],
                "the pool closes no connection of the member"
            );
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    /// The LAN writes only an address that the book did not hold. One that another source wrote before is not its own, also
    /// when the LAN names it too: a dial of the member needs it after the end of the mDNS record.
    #[cfg(feature = "host")]
    #[test]
    fn an_address_that_another_source_wrote_stays_when_the_lan_member_is_gone() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let first: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let second: SocketAddr = "192.0.2.2:4000".parse().expect("an address");
            let [gone, moved] = [1, 2].map(|seed| member(seed).with_ip_addr(first));
            for address in [&gone, &moved] {
                lookup::add_peer_addr(&state.address_book, address.clone());
                super::on_lan_event(LanEvent::Seen(address.clone()), &mut state, &context).await;
            }

            super::on_lan_event(LanEvent::Gone(gone.id), &mut state, &context).await;
            let elsewhere = member(2).with_ip_addr(second);
            super::on_lan_event(LanEvent::Seen(elsewhere), &mut state, &context).await;
            super::on_lan_event(LanEvent::Gone(moved.id), &mut state, &context).await;

            for address in [&gone, &moved] {
                assert_eq!(
                    booked(&state, address.id),
                    [TransportAddr::Ip(first)],
                    "the address of the other source"
                );
            }
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    /// A member can have a dial address with no hint of its nickname: the proof of its endpoint gives it. It is a member of
    /// the roster like each other one, so it keeps its entry.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_roster_with_no_hint_keeps_its_address_when_the_lan_loses_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let port: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let address = member(1).with_ip_addr(port);
            super::on_lan_event(LanEvent::Seen(address.clone()), &mut state, &context).await;
            let key = testing::test_key("carol");
            state.names.insert(key, testing::nick("carol"));
            state.peers.insert(key);
            state.proven_endpoints.trust(key, address.id);
            assert!(
                !state.endpoint_is_bound(address.id),
                "no hint names the endpoint"
            );
            assert!(
                state.member_address_of(address.id).is_some(),
                "the roster names the endpoint"
            );

            super::on_lan_event(LanEvent::Gone(address.id), &mut state, &context).await;

            assert_eq!(
                booked(&state, address.id),
                [TransportAddr::Ip(port)],
                "the address of a member of the roster"
            );
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    /// A linked member that moves keeps the address of its link. When the link ended and the LAN lost the member, the
    /// address that it had before the move goes too.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_that_moved_while_it_was_linked_leaves_no_address() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let first: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let second: SocketAddr = "192.0.2.2:4000".parse().expect("an address");
            let [before, after] = [first, second].map(|port| member(1).with_ip_addr(port));
            super::on_lan_event(LanEvent::Seen(before.clone()), &mut state, &context).await;
            state.linked_endpoints.insert(before.id);
            super::on_lan_event(LanEvent::Seen(after), &mut state, &context).await;
            assert_eq!(
                booked(&state, before.id),
                [TransportAddr::Ip(first)],
                "the address of the link"
            );
            state.unlink(before.id);

            super::on_lan_event(LanEvent::Gone(before.id), &mut state, &context).await;

            assert_eq!(booked(&state, before.id), [], "a member that is gone");
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }

    /// A member that the LAN lost and shows again is asked at once, at the address of the new record, and gets a link.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_comes_back_gets_a_link() {
        links_after_a_dead_address(true);
    }

    /// The same for a member that moves while the dial to its old address is still open.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_moves_during_a_dial_gets_a_link() {
        links_after_a_dead_address(false);
    }

    #[cfg(feature = "host")]
    fn links_after_a_dead_address(is_lost_between: bool) {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            state.address_book = lookup::address_book(&node.endpoint);
            let endpoint = iroh::Endpoint::bind(presets::Minimal)
                .await
                .expect("bind the member");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let router: Router = Router::builder(endpoint.clone())
                .accept(iroh_gossip::ALPN, gossip.clone())
                .spawn();
            // The topic of `LaneNode`.
            let topic = TopicId::from_bytes([7u8; 32]);
            let mut events = gossip.subscribe(topic, vec![]).await.expect("the topic");
            let port: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let unreachable = EndpointAddr::new(endpoint.id()).with_ip_addr(port);

            super::on_lan_event(LanEvent::Seen(unreachable), &mut state, &context).await;
            if is_lost_between {
                super::on_lan_event(LanEvent::Gone(endpoint.id()), &mut state, &context).await;
            }
            super::on_lan_event(LanEvent::Seen(endpoint.addr()), &mut state, &context).await;

            let linked = async {
                while let Some(event) = events.next().await {
                    if event.expect("an event") == Event::NeighborUp(node.endpoint.id()) {
                        return true;
                    }
                }
                false
            };
            assert_eq!(
                time::timeout(Duration::from_secs(30), linked).await,
                Ok(true),
                "the member has no link at its new address"
            );
            node.stop_gossip().await;
            router.shutdown().await.expect("the member ends");
            node.endpoint.close().await;
        });
    }

    /// A member of this mesh that the LAN names and that is not a neighbor is a sign that
    /// another group of the mesh may exist: the re-check of a holder comes back to its fast base.
    #[cfg(feature = "host")]
    #[test]
    fn a_member_of_the_lan_that_is_not_a_neighbor_is_a_sign_of_a_second_group() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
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
