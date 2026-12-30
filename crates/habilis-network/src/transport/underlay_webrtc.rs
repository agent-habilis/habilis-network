//! A `WebRTC` leg on the multihop underlay, so that a cell can be forwarded over a
//! session between two members that have no IP path to each other.
//!
//! The underlay is an endpoint of its own with its own key. It gets its own
//! `WebRtcHandle`, its own admission table (cap G) and the signal protocol on
//! its router. A session opens only to a member whose application path is
//! `WebRTC`: where IP works, the underlay reaches the member over IP already. A
//! node without `udp` has an underlay with no IP socket, and a session opens to
//! every member it holds a link vector from.
//!
//! The members are read from the roster, not from the live gossip links. The
//! relay watcher closes a gossip link on purpose, and a route that other
//! members use must not end with it. So there is one session per known member
//! that needs one, and the cap of the admission table bounds them.

mod allowed;
pub(crate) use allowed::Allowed;
mod named_underlays;
pub(crate) use named_underlays::NamedUnderlays;
mod plan;
pub(crate) use plan::plan;
mod tick;
pub(crate) use tick::{held_members, tick, tick_now};
mod underlay_signal_gate;
pub(crate) use underlay_signal_gate::UnderlaySignalGate;
mod underlay_web_rtc;
pub(crate) use underlay_web_rtc::UnderlayWebRtc;

#[cfg(test)]
mod tests {
    use crate::transport::UdpTransport;
    use iroh::{EndpointId, SecretKey};
    use std::net::SocketAddr;

    use iroh::endpoint::presets;
    use iroh::protocol::Router;
    use iroh::{Endpoint, EndpointAddr, RelayMode};

    use super::plan::{self, Plan};
    use super::{Allowed, NamedUnderlays, UnderlaySignalGate, UnderlayWebRtc, tick};
    use crate::transport::ceiling::DialReason;
    use crate::transport::probe::PathKind;
    use crate::transport::{
        IceProfile, MESH_WEBRTC_SIGNAL_ALPN, SignalAdmission, WebRtcSignalAcceptor,
    };
    use habilis_network_iroh_multihop_transport::{HandleConfig, MultihopHandle, underlay_secret};

    use crate::lookup::EndpointError;
    use crate::transport::webrtc;
    use crate::transport::webrtc::signal_deadlines::SignalDeadlines;
    use crate::util::clock::Instant;
    use crate::util::tuning;
    use crate::{lookup, testing};
    use iroh::endpoint;
    use std::cell::Cell;
    use std::collections::{BTreeSet, HashSet};
    use std::time::{Duration, Duration as std_Duration};
    use std::{error, io};
    use tokio::{time, time as tokio_time};
    fn id(seed: u8) -> EndpointId {
        SecretKey::from_bytes(&[seed; 32]).public()
    }

    /// Two ids, the lower first.
    fn ordered() -> (EndpointId, EndpointId) {
        let (first, second) = (id(1), id(2));
        if first < second {
            (first, second)
        } else {
            (second, first)
        }
    }

    /// A neighbor listed twice takes one place of the room, not two: the cap goes to different peers.
    #[test]
    fn a_neighbor_listed_twice_takes_one_place_of_the_room() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        let other = (3..=250)
            .map(id)
            .find(|candidate| low < *candidate && *candidate != high)
            .expect("an id above the low one");
        let (first, second) = if high < other {
            (high, other)
        } else {
            (other, high)
        };
        assert_eq!(
            plan::plan(low, &[first, first, second], &[first, second], &[], 2).dial,
            [first, second],
            "the room of two goes to two different peers"
        );
    }

    #[test]
    fn the_lower_id_dials_a_wanted_neighbor_with_no_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        assert_eq!(
            plan::plan(low, &[high], &[high], &[], usize::MAX),
            Plan {
                dial: vec![high],
                detach: vec![]
            },
            "the lower id dials a wanted neighbor with no session"
        );
    }

    #[test]
    fn the_higher_id_waits_to_be_dialed() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        assert_eq!(
            plan::plan(high, &[low], &[low], &[], usize::MAX),
            Plan::default(),
            "the higher id waits to be dialed"
        );
    }

    #[test]
    fn a_neighbor_that_has_a_session_is_not_dialed_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        assert_eq!(
            plan::plan(low, &[high], &[high], &[high], usize::MAX),
            Plan::default(),
            "a neighbor with a session is not dialed again"
        );
    }

    #[test]
    fn a_session_with_a_peer_that_is_not_kept_is_detached() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        assert_eq!(
            plan::plan(low, &[], &[], &[high], usize::MAX),
            Plan {
                dial: vec![],
                detach: vec![high]
            },
            "a session with a peer that is not kept is detached"
        );
    }

    #[test]
    fn a_session_with_a_kept_peer_stays_even_when_it_is_not_wanted() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        assert_eq!(
            plan::plan(low, &[], &[high], &[high], usize::MAX),
            Plan::default(),
            "a session with a kept peer stays even when it is not wanted"
        );
    }

    fn neighbor_kinds(
        walking: EndpointId,
        on_ip: EndpointId,
        on_relay: EndpointId,
    ) -> impl Fn(EndpointId) -> Option<PathKind> {
        move |member| {
            if member == walking {
                Some(PathKind::WebRtc)
            } else if member == on_ip {
                Some(PathKind::Ip)
            } else if member == on_relay {
                Some(PathKind::Relay)
            } else {
                None
            }
        }
    }

    #[test]
    fn only_a_neighbor_whose_application_path_is_webrtc_is_wanted() {
        let _guard = ::habilis_network_test_tracing::init();
        let (webrtc, ip, relay, unknown) = (id(11), id(12), id(13), id(14));
        let neighbors: Vec<(EndpointId, EndpointAddr)> = [webrtc, ip, relay, unknown]
            .into_iter()
            .map(|member| (member, reachable_over_ip(id(member.as_bytes()[0] ^ 0x55))))
            .collect();
        let wanted = plan::wanted_underlays(
            &neighbors,
            UdpTransport::Present,
            neighbor_kinds(webrtc, ip, relay),
        );
        assert_eq!(
            wanted,
            vec![&neighbors[0].1],
            "only a neighbor whose application path is webrtc is wanted"
        );
    }

    /// The underlay address of a neighbor that has an IP socket.
    fn reachable_over_ip(underlay: EndpointId) -> EndpointAddr {
        EndpointAddr::new(underlay).with_ip_addr("127.0.0.1:4433".parse().expect("an address"))
    }

    /// The underlay address of a neighbor without an IP socket, as its link vector gives it: the
    /// relay and nothing else.
    fn relay_only(underlay: EndpointId) -> EndpointAddr {
        EndpointAddr::new(underlay).with_relay_url("https://relay.test".parse().expect("a url"))
    }

    /// A neighbor whose underlay address has no IP entry (a node without `udp`) can only be
    /// reached by a session, so a node with `udp` wants it too, whatever the application path is.
    /// A neighbor with an IP entry on the relay path is not wanted.
    #[test]
    fn a_neighbor_whose_underlay_has_no_ip_is_wanted_by_a_node_with_udp() {
        let _guard = ::habilis_network_test_tracing::init();
        let (no_ip, with_ip) = (id(41), id(42));
        let neighbors = vec![
            (no_ip, relay_only(id(51))),
            (with_ip, reachable_over_ip(id(52))),
        ];
        let on_relay = |_member: EndpointId| Some(PathKind::Relay);
        assert_eq!(
            plan::wanted_underlays(&neighbors, UdpTransport::Present, on_relay),
            vec![&neighbors[0].1],
            "a neighbor whose underlay has no ip is wanted by a node with udp"
        );
    }

    /// A neighbor that is wanted keeps its session: the plan dials a wanted neighbor and detaches a session that is
    /// not kept, so a neighbor that is wanted and not kept is dialed one tick and detached the next, for ever. A
    /// neighbor whose application path is on IP, and whose underlay address has no IP entry, is such a neighbor.
    #[test]
    fn every_wanted_neighbor_is_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let (member, other) = (id(61), id(62));
        let neighbors = vec![(member, relay_only(id(63)))];
        let on_ip = neighbor_kinds(other, member, other);

        let wanted = plan::wanted_underlays(&neighbors, UdpTransport::Present, &on_ip);
        let kept = plan::kept_underlays(&neighbors, UdpTransport::Present, &on_ip);

        let wanted_ids: Vec<EndpointId> = wanted.iter().map(|address| address.id).collect();
        assert!(
            wanted_ids.iter().all(|peer| kept.contains(peer)),
            "a neighbor on IP whose underlay has no IP is wanted and not kept: wanted {wanted_ids:?}, kept {kept:?}"
        );
    }

    /// The rule above is for the lower id: `plan` dials only from there. A node with the higher
    /// underlay id wants the session and waits for the offer.
    #[test]
    fn the_higher_underlay_id_wants_a_session_and_does_not_dial() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        assert_eq!(
            plan::plan(high, &[low], &[low], &[], usize::MAX),
            Plan::default(),
            "the higher underlay id wants a session and does not dial"
        );
        assert_eq!(
            plan::plan(low, &[high], &[high], &[], usize::MAX).dial,
            vec![high],
            "the lower underlay id dials the higher one's neighbor"
        );
    }

    /// A node without `udp` has no IP on its underlay: the session is the only path to every
    /// neighbor, so each one is wanted, whatever the application path is (a lookup-only mesh
    /// can leave the pair on the relay or unread).
    #[test]
    fn a_node_without_udp_wants_a_session_to_every_neighbor() {
        let _guard = ::habilis_network_test_tracing::init();
        let (webrtc, ip, relay, unknown) = (id(11), id(12), id(13), id(14));
        let neighbors: Vec<(EndpointId, EndpointAddr)> = [webrtc, ip, relay, unknown]
            .into_iter()
            .map(|member| (member, EndpointAddr::new(id(member.as_bytes()[0] ^ 0x55))))
            .collect();
        let wanted = plan::wanted_underlays(
            &neighbors,
            UdpTransport::Absent,
            neighbor_kinds(webrtc, ip, relay),
        );
        let all: Vec<&EndpointAddr> = neighbors.iter().map(|(_, address)| address).collect();
        assert_eq!(
            wanted, all,
            "a node without udp wants a session to every neighbor"
        );
    }

    #[test]
    fn a_denied_member_is_not_a_neighbor_of_the_underlay() {
        let _guard = ::habilis_network_test_tracing::init();
        let (kept, denied) = (id(21), id(22));
        let neighbors: Vec<(EndpointId, EndpointAddr)> = [kept, denied]
            .into_iter()
            .map(|member| (member, EndpointAddr::new(id(member.as_bytes()[0] ^ 0x55))))
            .collect();
        let left = plan::undenied(neighbors.clone(), |member| member == denied);
        assert_eq!(
            left,
            vec![neighbors[0].clone()],
            "a denied member is not a neighbor of the underlay"
        );
    }

    /// **A nudge is a dial, so only the session of its own round gets one.** A round that was given up has no session.
    #[test]
    fn a_round_that_was_given_up_nudges_nobody() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let peer = testing::endpoint_id(1);
            for given_up in [false, true] {
                let admission = SignalAdmission::new(4);
                let hub = testing::FakeHub::default();
                let round = admission.try_admit_offer(peer, &hub).expect("a free slot");
                if given_up {
                    admission.take_back_round(peer, round.epoch(), &hub);
                }
                hub.attach(peer);
                let nudges = Cell::new(0_usize);

                tick::after_attach(&round, async { nudges.set(nudges.get() + 1) }).await;

                let expected = usize::from(!given_up);
                assert_eq!(nudges.get(), expected, "given up {given_up}: the nudges");
            }
        });
    }

    /// A neighbor whose path is not read for the moment (an idle connection of the
    /// pool closed), or is on another rung, keeps its session. It goes only when
    /// the neighbor leaves the view or the pair climbs to IP.
    #[test]
    fn a_session_is_detached_only_when_the_neighbor_climbs_to_ip_or_leaves() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = ordered();
        let (member, other) = (id(31), id(32));
        let neighbor = vec![(member, reachable_over_ip(high))];
        let kept_with = |kind_of: &dyn Fn(EndpointId) -> Option<PathKind>| {
            plan::kept_underlays(&neighbor, UdpTransport::Present, kind_of)
        };

        let on_webrtc = kept_with(&neighbor_kinds(member, other, other));
        assert_eq!(
            plan::plan(low, &[], &on_webrtc, &[high], usize::MAX),
            Plan::default(),
            "a session is detached only when the neighbor climbs to ip or leaves"
        );
        let unread = kept_with(&neighbor_kinds(other, other, other));
        assert_eq!(
            plan::plan(low, &[], &unread, &[high], usize::MAX),
            Plan::default(),
            "unread"
        );
        let on_relay = kept_with(&neighbor_kinds(other, other, member));
        assert_eq!(
            plan::plan(low, &[], &on_relay, &[high], usize::MAX),
            Plan::default(),
            "relay"
        );

        let on_ip = kept_with(&neighbor_kinds(other, member, other));
        assert_eq!(
            plan::plan(low, &[], &on_ip, &[high], usize::MAX),
            Plan {
                dial: vec![],
                detach: vec![high]
            },
            "the pair climbed to IP"
        );

        let left = plan::kept_underlays(
            &[],
            UdpTransport::Present,
            neighbor_kinds(member, other, other),
        );
        assert_eq!(
            plan::plan(low, &[], &left, &[high], usize::MAX),
            Plan {
                dial: vec![],
                detach: vec![high]
            },
            "the member left the roster"
        );
    }

    /// A refusal at the cap in a round of the underlay waits on its own clock. It is not a failed round, which stays
    /// until a success.
    #[test]
    fn a_refusal_of_an_underlay_round_is_no_failed_round() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let admission = SignalAdmission::new(4);
            let hub = testing::FakeHub::default();
            let peer = id(1);
            let round = admission.try_admit_offer(peer, &hub).expect("a free slot");

            tick::note_error(&round, &End::AtCap.error(peer));

            assert!(
                !admission.has_failed_round(&peer),
                "a refusal counts as a failed round"
            );
            assert!(admission.on_refusal_cooldown(&peer), "no wait runs");
        });
    }

    /// What each offer to the peer of a test ends with.
    #[derive(Debug, Clone, Copy)]
    enum End {
        Failed,
        TurnedAway,
        AtCap,
    }

    impl End {
        fn error(self, remote: EndpointId) -> EndpointError {
            let ended = io::Error::other("the exchange ended");
            let source: Box<dyn error::Error + Send + Sync> = Box::new(ended);
            match self {
                Self::Failed => EndpointError::Internal(source),
                Self::TurnedAway => EndpointError::NotANeighbor { remote, source },
                Self::AtCap => EndpointError::CapRefused { remote, source },
            }
        }
    }

    /// How many offers a node makes in 10 minutes to a peer that ends each one at once with the next error of `ends`.
    /// The test moves the clock of the table itself, 100 ms for each pass, as if the table rang all the time. A note of a
    /// refusal reads the real clock, so the clock of the test starts 1 hour later: each refusal is over there, and the pace
    /// alone is left.
    fn offers_in_10_minutes(ends: &[End]) -> usize {
        let admission = SignalAdmission::new_route_table(8);
        let remote = id(1);
        let hub = lookup::build_webrtc_handle(id(2));
        let started = Instant::now() + Duration::from_secs(3600);
        let mut row = ends.iter().cycle();
        let mut offers = 0;
        for pass in 0..6_000 {
            let now = started + Duration::from_millis(100 * pass);
            if let Ok(round) = admission.try_admit_offer_at(remote, &hub, now) {
                let next = row.next().expect("a row with no end");
                tick::note_error(&round, &next.error(remote));
                offers += 1;
            }
        }
        offers
    }

    /// **No end that is no session starts the row of offers over.** Each offer doubles the wait before the next one, up to
    /// the alive period.
    #[test]
    fn a_peer_that_ends_each_offer_gets_few_of_them() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for ends in [
                &[End::Failed][..],
                &[End::Failed, End::TurnedAway],
                &[End::AtCap],
            ] {
                let offers = offers_in_10_minutes(ends);
                // Offers at 0, 1, 3, 7 and 15 s, then 1 each 30 s from 31 s on.
                assert_eq!(offers, 5 + (600 - 31) / 30 + 1, "{ends:?}");
            }
        });
    }

    /// **A member that no round can start with now takes no place of the room.** The room goes to the members
    /// that a round can start with.
    #[test]
    fn a_member_that_rests_or_waits_leaves_its_place_to_the_others() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut ids: Vec<EndpointId> = (1..=4).map(id).collect();
            ids.sort_unstable();
            let (local, wanted) = (ids[0], &ids[1..]);
            let admission = SignalAdmission::new_route_table(8);
            admission.note_round_failed(wanted[0]);
            admission.note_refused(wanted[1]);

            let ready = plan::ready_underlays(&admission, wanted);
            let planned = plan::plan(local, &ready, wanted, &[], 1);

            assert_eq!(
                planned.dial,
                wanted[2..],
                "the one that a round can start with"
            );
        });
    }

    /// **Each member gets 1 round in each turn.** The order is the end of the last round, and not the id.
    #[test]
    fn a_member_waits_for_1_turn_of_the_others_at_most() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let mut ids: Vec<EndpointId> = (1..=10).map(id).collect();
            ids.sort_unstable();
            let (local, wanted) = (ids[0], &ids[1..]);
            let admission = SignalAdmission::new_route_table(8);
            let mut offered = Vec::new();
            while offered.len() < wanted.len() * 4 {
                let ready = plan::ready_underlays(&admission, wanted);
                let planned = plan::plan(local, &ready, wanted, &[], 4);
                for member in planned.dial {
                    admission.note_round_failed(member);
                    offered.push(member);
                }
                time::sleep(tuning::FAILED_ROUND_RETRY_MAX * 2).await;
            }
            for (number, turn) in offered.chunks_exact(wanted.len()).enumerate() {
                let served: BTreeSet<&EndpointId> = turn.iter().collect();
                assert_eq!(
                    served.len(),
                    wanted.len(),
                    "members with a round in turn {number}"
                );
            }
        });
    }

    async fn multihop_handle(config: HandleConfig) -> MultihopHandle {
        let secret = SecretKey::generate();
        let builder = Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(&secret))
            .relay_mode(RelayMode::Disabled);
        let underlay = builder.bind().await.expect("bind an underlay");
        MultihopHandle::new(&secret, underlay, config).expect("a handle")
    }

    /// **The rounds with a member live as long as the member, and not as long as its link vector.** A vector that
    /// expires ends neither the place of its member in the order nor its wait.
    #[test]
    fn a_member_with_no_link_vector_for_a_time_keeps_its_rounds() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let max_age = Duration::from_millis(400);
            let ours = multihop_handle(HandleConfig::default().vector_max_age(max_age)).await;
            let alice = multihop_handle(HandleConfig::default()).await;
            let bob = multihop_handle(HandleConfig::default()).await;
            let endpoint = loopback_endpoint().await;
            let leg = UnderlayWebRtc {
                handle: lookup::build_webrtc_handle(endpoint.id()),
                admission: SignalAdmission::new_route_table(8),
                book: lookup::address_book(&endpoint),
                endpoint,
                allowed: Allowed::default(),
                named: NamedUnderlays::default(),
            };
            let mut state = testing::fresh_state();
            for (name, member) in [("alice", &alice), ("bob", &bob)] {
                let key = testing::test_key(name);
                state.names.insert(key, testing::nick(name));
                state.peers.insert(key);
                let address = EndpointAddr::new(member.app_id().get());
                state.bind_peer_endpoint(key, testing::nick(name), address);
            }
            state.multihop = Some(ours.clone());
            state.underlay_webrtc = Some(leg.clone());
            let underlays = [&alice, &bob].map(|member| member.underlay_addr().id);
            let vectors_arrive = || {
                for member in [&alice, &bob] {
                    let vector = member.link_vector(vec![(ours.app_id(), 1)]);
                    assert!(ours.feed_topology(vector), "the vector is new to us");
                }
                tick::tick_now(&state);
            };
            let rounds = || {
                let table = &leg.admission;
                underlays.map(|peer| (table.last_round_end(&peer), table.has_failed_round(&peer)))
            };
            vectors_arrive();
            for peer in underlays {
                leg.admission.note_round_failed(peer);
            }
            let before = rounds();
            assert!(before[0].0.is_some() && before[0] < before[1], "{before:?}");

            time::sleep(max_age * 2).await;
            assert_eq!(ours.expire_stale(), 2, "the vectors expire");
            tick::tick_now(&state);
            let allowed = underlays.map(|peer| leg.allowed.contains(&peer));
            assert_eq!(allowed, [false, false], "no vector names them now");
            vectors_arrive();

            assert_eq!(
                rounds(),
                before,
                "alice and bob, in the order of their turns"
            );
            for handle in [ours, alice, bob] {
                handle.close().await;
            }
            leg.endpoint.close().await;
        });
    }

    /// **An underlay whose session ends right after its attach rests, as after a failed round.** The end of a session
    /// makes a tick, so with no rest the tick offers again at once each time.
    #[test]
    fn an_underlay_whose_session_ends_at_once_rests() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ours = multihop_handle(HandleConfig::default()).await;
            let alice = multihop_handle(HandleConfig::default()).await;
            let endpoint = loopback_endpoint().await;
            let leg = UnderlayWebRtc {
                handle: lookup::build_webrtc_handle(endpoint.id()),
                admission: SignalAdmission::new_route_table(8),
                book: lookup::address_book(&endpoint),
                endpoint,
                allowed: Allowed::default(),
                named: NamedUnderlays::default(),
            };
            let mut state = testing::fresh_state();
            let key = testing::test_key("alice");
            state.names.insert(key, testing::nick("alice"));
            state.peers.insert(key);
            let address = EndpointAddr::new(alice.app_id().get());
            state.bind_peer_endpoint(key, testing::nick("alice"), address);
            state.multihop = Some(ours.clone());
            state.underlay_webrtc = Some(leg.clone());
            let vector = alice.link_vector(vec![(ours.app_id(), 1)]);
            assert!(ours.feed_topology(vector), "the vector is new to us");
            tick::tick_now(&state);
            let underlay = alice.underlay_addr().id;
            let round = leg.admission.try_admit_offer(underlay, &leg.handle);
            let round = round.expect("a round starts");
            assert!(round.note_session_for(DialReason::Demand), "it is ours");

            tick::tick_now(&state);

            assert!(leg.admission.is_resting(&underlay), "alice rests");
            for handle in [ours, alice] {
                handle.close().await;
            }
            leg.endpoint.close().await;
        });
    }

    #[test]
    fn an_underlay_goes_when_its_member_goes_or_names_another_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let named = NamedUnderlays::default();
        let (alice, bob) = (id(61), id(62));
        let both: HashSet<EndpointId> = [alice, bob].into_iter().collect();
        let first = [(alice, relay_only(id(71))), (bob, relay_only(id(72)))];
        named.refresh(&first, &both);

        let renamed = named.refresh(&[(alice, relay_only(id(73)))], &both);
        let left = named.refresh(&[], &[bob].into_iter().collect());

        let ids = |seeds: &[u8]| seeds.iter().map(|seed| id(*seed)).collect();
        assert_eq!(
            renamed,
            ids(&[73, 72]),
            "the new id of alice, and no old one"
        );
        assert_eq!(left, ids(&[72]), "bob stays, and alice left");
    }

    /// A session is named by the underlay id of its member, and the edge by the member id.
    #[test]
    fn a_member_whose_underlay_holds_a_session_is_listed_by_its_member_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let (with_session, without) = (id(61), id(62));
        let neighbors = vec![
            (with_session, relay_only(id(71))),
            (without, relay_only(id(72))),
        ];
        assert_eq!(
            tick::members_with_session(&neighbors, &[id(71)]),
            vec![with_session],
            "a member whose underlay holds a session is listed by its member id"
        );
        assert!(
            tick::members_with_session(&neighbors, &[]).is_empty(),
            "a member without a session is not listed"
        );
    }

    #[test]
    fn plan_dials_the_lowest_ids_that_the_room_allows() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut ids: Vec<EndpointId> = (1..=4).map(id).collect();
        ids.sort_unstable();
        let (low, higher) = (ids[0], ids[1..].to_vec());
        let all = plan::plan(low, &higher, &higher, &[], usize::MAX);
        assert_eq!(all.dial, higher, "no limit: every wanted id above ours");
        let one = plan::plan(low, &higher, &higher, &[], 1);
        assert_eq!(one.dial, higher[..1].to_vec(), "room 1: the lowest id");
        let none = plan::plan(low, &higher, &higher, &[], 0);
        assert!(none.dial.is_empty(), "no room: no offer");
    }

    async fn loopback_endpoint() -> Endpoint {
        let builder = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .bind_addr(SocketAddr::from(([127, 0, 0, 1], 0)))
            .expect("valid bind addr");
        builder.bind().await.expect("bind a loopback endpoint")
    }

    /// A failed offer frees its slot, and the end of a round wakes the tick: the tick must not
    /// offer to the same neighbor again at once.
    #[test]
    fn a_tick_after_a_failed_offer_does_not_offer_again_at_once() {
        let guard = ::habilis_network_test_tracing::init();
        // The offer dials the underlay of the member, whose router accepts only the forward
        // protocol: its refusal of the signal protocol is how the offer fails.
        guard.expect_warn("iroh::protocol", "peer doesn't support any known protocol");
        ::habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            let endpoint = loopback_endpoint().await;
            let underlay = UnderlayWebRtc {
                handle: lookup::build_webrtc_handle(endpoint.id()),
                admission: SignalAdmission::new(4),
                book: lookup::address_book(&endpoint),
                allowed: Allowed::default(),
                named: NamedUnderlays::default(),
                endpoint: endpoint.clone(),
            };
            let multihop = || async {
                let secret = SecretKey::generate();
                let builder = Endpoint::builder(presets::Minimal)
                    .secret_key(underlay_secret(&secret))
                    .relay_mode(RelayMode::Disabled);
                let under = builder.bind().await.expect("bind an underlay");
                let handle = MultihopHandle::new(&secret, under.clone(), HandleConfig::default());
                (handle.expect("a handle"), under)
            };
            let (me, my_underlay) = multihop().await;
            // We offer only to a higher underlay id. This member does not speak the signal
            // protocol, so the offer fails at once.
            let (member, member_underlay) = loop {
                let (member, under) = multihop().await;
                if under.id() > endpoint.id() {
                    break (member, under);
                }
                under.close().await;
            };
            assert!(
                me.feed_topology(member.link_vector(vec![(me.app_id(), 1)])),
                "the vector is new to us"
            );
            let mut state = testing::fresh_state();
            state.multihop = Some(me);
            state.local_udp_transport = UdpTransport::Absent;
            state.peer_endpoints.insert(
                testing::nick("bob"),
                EndpointAddr::new(member.app_id().get()),
            );

            tick(&state, &underlay);
            assert_eq!(underlay.admission.in_flight(), 1, "the first offer");
            for _ in 0..80 {
                if underlay.admission.in_flight() == 0 {
                    break;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(underlay.admission.in_flight(), 0, "the offer failed");

            tick(&state, &underlay);
            assert_eq!(underlay.admission.in_flight(), 0, "no offer at once");
            // The router task of the member logs the refusal, and the dial can end before that
            // task has run: the close of its underlay waits for the line.
            for _ in 0..100 {
                if ::habilis_network_test_tracing::saw_warn(
                    "iroh::protocol",
                    "peer doesn't support any known protocol",
                ) {
                    break;
                }
                time::sleep(Duration::from_millis(50)).await;
            }
            my_underlay.close().await;
            member_underlay.close().await;
            endpoint.close().await;
        });
    }

    /// The code that the gate closes a connection with when the dialer is not a
    /// neighbor.
    fn closed_with(reason: &endpoint::ConnectionError) -> Option<u64> {
        match reason {
            endpoint::ConnectionError::ApplicationClosed(close) => {
                Some(close.error_code.into_inner())
            }
            endpoint::ConnectionError::VersionMismatch
            | endpoint::ConnectionError::TransportError(_)
            | endpoint::ConnectionError::ConnectionClosed(_)
            | endpoint::ConnectionError::Reset
            | endpoint::ConnectionError::TimedOut
            | endpoint::ConnectionError::LocallyClosed
            | endpoint::ConnectionError::CidsExhausted => None,
        }
    }

    #[test]
    fn the_gate_refuses_a_signal_from_an_endpoint_that_is_not_a_neighbor() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (logs, _log_guard) = testing::LogCapture::start(tracing::Level::DEBUG);
            let server = loopback_endpoint().await;
            let allowed = Allowed::default();
            let acceptor: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                lookup::build_webrtc_handle(server.id()),
                server.clone(),
                lookup::address_book(&server.clone()),
                server.id(),
                SignalAdmission::new(4),
                IceProfile { host_only: true },
            );
            let router: Router = testing::serve_signal(
                Router::builder(server.clone()),
                UnderlaySignalGate::new(acceptor, allowed.clone()),
            )
            .spawn();
            let client = loopback_endpoint().await;

            let refused = client
                .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                .await
                .expect("the connection opens");
            let reason = tokio_time::timeout(std_Duration::from_secs(5), refused.closed())
                .await
                .expect("the gate closes the connection of a stranger");
            assert_eq!(closed_with(&reason), Some(9), "{reason:?}");
            let logged = logs.text();
            assert!(
                logged.contains("underlay signal refused")
                    && logged.contains(&client.id().to_string()),
                "the refusal names the peer and the reason: {logged}"
            );

            // Once the client is a neighbor, the gate hands the connection to the
            // acceptor, which waits for an offer and does not close it.
            allowed.replace([client.id()].into_iter().collect());
            let accepted = client
                .connect(server.addr(), MESH_WEBRTC_SIGNAL_ALPN)
                .await
                .expect("the connection opens");
            assert!(
                tokio_time::timeout(std_Duration::from_millis(700), accepted.closed())
                    .await
                    .is_err(),
                "a neighbor is not turned away"
            );
            router.shutdown().await.expect("the router stops");
        });
    }

    /// The offerer must tell a stranger's turn-away from a refusal at the cap: the first is a
    /// race that the next offer wins, the second backs off.
    #[test]
    fn an_offer_that_the_gate_turns_away_is_told_apart_from_a_cap_refusal() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let server = loopback_endpoint().await;
            let allowed = Allowed::default();
            let acceptor: WebRtcSignalAcceptor = WebRtcSignalAcceptor::new(
                lookup::build_webrtc_handle(server.id()),
                server.clone(),
                lookup::address_book(&server.clone()),
                server.id(),
                SignalAdmission::new(4),
                IceProfile { host_only: true },
            );
            let router: Router = testing::serve_signal(
                Router::builder(server.clone()),
                UnderlaySignalGate::new(acceptor, allowed.clone()),
            )
            .spawn();
            let client = loopback_endpoint().await;
            let handle = lookup::build_webrtc_handle(client.id());
            let book = lookup::address_book(&client);

            let error = webrtc::dial_signal::dial_signal_with(
                &client,
                &book,
                server.addr(),
                &handle,
                SignalDeadlines::DEFAULT,
                IceProfile { host_only: true },
            )
            .await
            .expect_err("the gate turns a stranger away");
            assert!(
                matches!(error, EndpointError::NotANeighbor { .. }),
                "the refusal is read from the close code: {error:#}"
            );
            assert!(
                !matches!(error, EndpointError::CapRefused { .. }),
                "a stranger is not a cap refusal: {error:#}"
            );

            // Once the client is a neighbor the same dial is not turned away as one.
            allowed.replace([client.id()].into_iter().collect());
            if let Ok(Err(late_error)) = time::timeout(
                Duration::from_secs(3),
                webrtc::dial_signal::dial_signal_with(
                    &client,
                    &book,
                    server.addr(),
                    &handle,
                    SignalDeadlines::DEFAULT,
                    IceProfile { host_only: true },
                ),
            )
            .await
            {
                assert!(
                    !matches!(late_error, EndpointError::NotANeighbor { .. }),
                    "a neighbor is not turned away: {late_error:#}"
                );
            }
            router.shutdown().await.expect("the router stops");
            client.close().await;
        });
    }
}

// 2 real nodes on a local relay, each with its event loop: the tick of the underlay, its table and its answerer.
#[cfg(all(test, feature = "host", feature = "iroh-test-utils"))]
mod node_tests {
    use std::time::Duration;

    use n0_future::time::{self, Instant};
    use tokio::sync::mpsc;

    use super::UnderlayWebRtc;
    use crate::daemon::config::EventLoopConfig;
    use crate::daemon::node::Node;
    use crate::daemon::setup::{SetupParams, setup_mesh};
    use crate::embed::SilentSink;
    use crate::lookup::{Bind, TransportOpts, test_relay};
    use crate::membership::{self, JoinOptions, MembershipApp};
    use crate::protocol::meshes::{Lookup, Transport};
    use crate::util::tuning;

    /// A node with no IP socket: its underlay reaches each member through a session only.
    async fn set_up(options: JoinOptions) -> (EventLoopConfig, UnderlayWebRtc) {
        let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
        let transports = TransportOpts::default().bind(Bind::Loopback).udp(false);
        let params = SetupParams::new(author, SilentSink)
            .max_connections(8)
            .transports(transports);
        let config = setup_mesh(kind, params).await.expect("a mesh sets up");
        let leg = config.transports.underlay_webrtc.clone();
        (config, leg.expect("the underlay has a WebRTC leg"))
    }

    fn spawn(config: EventLoopConfig) -> Node<MembershipApp> {
        let (inbound, _) = mpsc::channel(1);
        let app = MembershipApp::new(inbound);
        Node::spawn(config, app, None)
    }

    /// **A peer that refuses the underlay offers rests between them.** The table of the answerer denies the offerer, so it
    /// refuses each offer of the test.
    #[test]
    fn a_peer_that_refuses_each_underlay_offer_is_left_to_rest() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // No offer lands, so the hop stays on the relay and becomes stuck. The test waits for that line, so that
            // it comes on a fast host as on a slow one.
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network_iroh_multihop_transport::underlay",
                "multihop underlay stays on the relay",
            );
            let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
            let options: JoinOptions = JoinOptions::default()
                .lookup(vec![Lookup::Relay])
                .transport(vec![Transport::WebRtc, Transport::Multihop])
                .relay_urls(vec![relay.to_string()]);
            let (alice_config, alice_leg) = set_up(options).await;
            let alice = spawn(alice_config);
            let mesh = alice.mesh_id().to_string();
            let (bob_config, bob_leg) = set_up(JoinOptions::default().mesh(Some(mesh))).await;
            // The lower underlay id offers.
            let (offerer, answerer) = if alice_leg.endpoint.id() < bob_leg.endpoint.id() {
                (&alice_leg, &bob_leg)
            } else {
                (&bob_leg, &alice_leg)
            };
            answerer.admission.deny(offerer.endpoint.id(), true);
            let bob = spawn(bob_config);

            let deadline = Instant::now() + Duration::from_secs(60);
            while offerer.admission.rounds_begun() == 0 {
                assert!(Instant::now() < deadline, "no underlay offer was made");
                time::sleep(Duration::from_millis(20)).await;
            }
            time::sleep(Duration::from_secs(5)).await;
            let offers = offerer.admission.rounds_begun();
            let stuck_by = Instant::now() + tuning::MULTIHOP_RELAY_STUCK * 2;
            while !::habilis_network_test_tracing::saw_warn(
                "habilis_network_iroh_multihop_transport::underlay",
                "multihop underlay stays on the relay",
            ) {
                assert!(Instant::now() < stuck_by, "the hop did not become stuck");
                time::sleep(Duration::from_millis(20)).await;
            }
            let (leaves_first, stays) = if offerer.endpoint.id() == alice_leg.endpoint.id() {
                (bob, alice)
            } else {
                (alice, bob)
            };
            leaves_first.leave().await.expect("the node leaves");
            let left = Instant::now();
            while offerer.admission.remembered_rounds() > 0
                && left.elapsed() < tuning::ALIVE_INTERVAL * 2
            {
                time::sleep(Duration::from_millis(20)).await;
            }
            let remembered = offerer.admission.remembered_rounds();
            stays.leave().await.expect("the node leaves");
            assert!(
                offers <= 10,
                "{offers} offers in 5 s, and each one was refused"
            );
            assert_eq!(remembered, 0, "entries of the member that left");
        });
    }
}
