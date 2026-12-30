use crate::lookup::{EndpointRole, TransportOpts};
use crate::protocol::meshes::{LookupOpts, RelayChoice};
use crate::transport::BeaconBegun;

#[cfg(all(feature = "host", feature = "dht"))]
use iroh::address_lookup::{AddressLookup, EndpointData, Error as LookupError, Item};
use iroh::address_lookup::{AddressLookupServices, EndpointInfo};
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId};
#[cfg(all(feature = "host", feature = "dht"))]
use n0_future::boxed::BoxStream;
#[cfg(all(feature = "host", feature = "dht"))]
use n0_future::stream;

use super::{
    Cause, Contest, DoorPlan, ProbePurpose, Rendezvous, RendezvousParams, RivalProbe, WhoAnswer,
    beacon_who, claim, releasable, rendezvous_addr, rival_probe, rung_ladder, spawn_rival_probe,
};
use crate::util::clock::Instant;
use iroh::SecretKey;
use iroh_gossip::{ALPN as GOSSIP_ALPN, Gossip, TopicId};
use tokio::sync::oneshot;

#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::beacon;
use crate::daemon::setup;
use crate::lookup;
use crate::lookup::AddressBook;
#[cfg(feature = "host")]
use crate::testing;
use crate::transport::{PathGate, PayloadPath, SignalAdmission};
use crate::util::tuning;
use n0_future::{task, task as n0future_task, time as n0future_time};
use std::collections::BTreeSet;
use std::time::Duration as std_Duration;
use std::{future, net, slice};
use tokio::sync::mpsc;
#[cfg(feature = "host")]
use tokio::time;
use tokio::{task as tokio_task, time as tokio_time};
/// Two ports of a ladder: the first is taken by `held` (a socket that says nothing, or another
/// mesh's beacon), the second is free.
fn ladder_of_two() -> (net::UdpSocket, Vec<u16>) {
    let first = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0))
        .expect("a loopback socket for the first rung");
    let ports = vec![
        first.local_addr().expect("its address").port(),
        testing::free_udp_port(),
    ];
    (first, ports)
}

/// A rung that says nothing is not a rung that is not ours: a host too loaded to answer reads
/// the same, and a bind cannot be taken back. One walk binds nothing on a silence, and costs
/// one attempt, not three: the owner of a silent rung held the caller's task for 3.5 s.
#[test]
fn one_walk_that_meets_a_silent_rung_binds_nothing_and_costs_one_attempt() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (silent, ports) = ladder_of_two();
        let mut params = public_params();
        params.bind_ports = ports;
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;

        let started = Instant::now();
        let claimed = claim::ensure(&params, &peer, &book, &mut beacon, None, &mut probe).await;
        let took = started.elapsed();

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        drop(silent);
        assert!(
            !claimed,
            "the walk read a rung that said nothing as foreign and bound the next one"
        );
        assert!(
            took < std_Duration::from_millis(1500),
            "the walk of a silent rung took {took:?}: one attempt is 1 s"
        );
    });
}

/// A rung that answers as another mesh's beacon is foreign for certain, and the walk binds the
/// next rung at once: it does not wait to be told twice.
#[test]
fn a_walk_that_meets_another_meshs_beacon_binds_the_next_rung_at_once() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (squat, ports) = ladder_of_two();
        let first = ports[0];
        drop(squat);
        let other_secret = SecretKey::generate();
        let mut other = public_params();
        other.id = other_secret.public();
        other.secret = other_secret;
        other.bind_ports = vec![first];
        let other_peer = loopback_endpoint().await;
        let other_book = lookup::address_book(&other_peer);
        let mut other_beacon = None;
        let mut other_probe = None;
        assert!(
            claim::ensure(
                &other,
                &other_peer,
                &other_book,
                &mut other_beacon,
                None,
                &mut other_probe,
            )
            .await,
            "the other mesh claims the first rung: {}",
            testing::port_states(&other.bind_ports)
        );

        let mut params = public_params();
        params.bind_ports = ports;
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        let started = Instant::now();
        let claimed = claim::ensure(&params, &peer, &book, &mut beacon, None, &mut probe).await;
        let took = started.elapsed();

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        if let Some(held) = other_beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        other_peer.close().await;
        assert!(
            claimed,
            "a foreign beacon is read as foreign: the next rung is bound"
        );
        assert!(
            took < std_Duration::from_millis(1500),
            "the walk took {took:?} to bind the rung after a foreign one"
        );
    });
}

/// Three of the four answers of a probe are told apart by what a listener does: a listener of
/// the identity that was asked for opens the connection, a listener of another identity fails
/// the handshake, and a port that nobody answers on says nothing. The fourth, a refusal, has
/// its own tests in `lookup`. The mapping is read from the error types of iroh, so this test
/// is what proves it on a real handshake.
#[test]
fn a_probe_tells_ours_from_foreign_from_no_answer() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use crate::lookup::{ProbeAnswer, probe_answer};
        use iroh::{EndpointAddr, EndpointId};
        use std::net::{Ipv4Addr, SocketAddr};
        // One prober per probe: iroh dials an identity and keeps every path it learned for it, so
        // a second dial of the same id from one endpoint can complete on the path of the first.
        async fn asked(address: EndpointAddr, timeout: std_Duration) -> ProbeAnswer {
            let prober = loopback_endpoint().await;
            let answer = probe_answer(&prober, address, timeout).await;
            prober.close().await;
            answer
        }

        let port = testing::free_udp_port();
        let mut params = public_params();
        params.bind_ports = vec![port];
        let holder = loopback_endpoint().await;
        let holder_book = lookup::address_book(&holder);
        let mut beacon = None;
        let mut holder_probe = None;
        assert!(
            claim::ensure(
                &params,
                &holder,
                &holder_book,
                &mut beacon,
                None,
                &mut holder_probe,
            )
            .await,
            "the beacon claims the rung: {}",
            testing::port_states(&params.bind_ports)
        );
        let silent =
            net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback socket");
        let at = |id: EndpointId, rung: u16| {
            EndpointAddr::new(id).with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, rung)))
        };
        let timeout = std_Duration::from_secs(2);

        let ours = asked(at(params.id, port), timeout).await;
        let foreign = asked(at(SecretKey::generate().public(), port), timeout).await;
        let none = asked(
            at(params.id, silent.local_addr().expect("its address").port()),
            std_Duration::from_secs(1),
        )
        .await;

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        holder.close().await;
        assert_eq!(ours, ProbeAnswer::Ours, "the asked probe answers ours");
        assert_eq!(
            foreign,
            ProbeAnswer::Foreign,
            "a handshake that failed is an answer"
        );
        assert_eq!(
            none,
            ProbeAnswer::NoAnswer,
            "a socket that says nothing is no answer"
        );
    });
}

/// A rung that stays silent is bound at the walk after it has been silent for the whole
/// reclaim window, and not before: the host that answers late is given the window, a rung
/// that nobody serves is not kept for ever.
#[test]
fn a_rung_that_stays_silent_for_the_whole_window_is_bound_at_a_later_walk() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{Held, RungWatch, walk_ladder};
        use crate::util::tuning::RECLAIM_WINDOW;

        let (silent, ports) = ladder_of_two();
        let first = ports[0];
        let mut params = public_params();
        params.bind_ports = ports;
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);

        // The first walk asks, and binds nothing.
        let asked = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;
        let report = tokio_time::timeout(std_Duration::from_secs(5), arrivals.recv())
            .await
            .expect("a probe task reports")
            .expect("the channel is open");
        rungs.note(report, Instant::now());
        // The rung says nothing: still no bind.
        let waited = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;
        let kept_free = beacon.is_none();
        // The rung has been silent for the window already.
        rungs.age_silence(first, RECLAIM_WINDOW + std_Duration::from_secs(1));
        let later = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;

        let bound = beacon.is_some();
        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        rungs.finish().await;
        peer.close().await;
        drop(silent);
        assert_eq!(
            asked,
            Held::Idle,
            "one walk binds nothing on a rung it has not read"
        );
        assert_eq!(waited, Held::Idle, "a silence binds nothing at once");
        assert!(kept_free, "a silent rung stays free for the whole window");
        assert_eq!(
            later,
            Held::Claimed,
            "a rung silent for the whole window is bound"
        );
        assert!(bound, "a rung that stays silent is bound at a later walk");
    });
}

/// Two silent rungs, and a free one after them: both are asked at once, both are passed when
/// they have been silent for the window, and the free one is bound. A walk that asked one
/// rung at a time would take two windows, and eight silent rungs eight.
#[test]
fn two_silent_rungs_are_asked_at_once_and_passed_and_the_free_one_after_them_is_bound() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{Held, RungWatch, walk_ladder};
        use crate::util::tuning::RECLAIM_WINDOW;

        let (first_socket, mut ports) = ladder_of_two();
        let (second_socket, second_ports) = ladder_of_two();
        let free = ports.pop().expect("the free port of the first ladder");
        ports.push(second_ports[0]);
        ports.push(free);
        let (first, second) = (ports[0], ports[1]);
        let mut params = public_params();
        params.bind_ports = ports;
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);

        let asked = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;
        // Both rungs are out at once: both report inside one second, not two.
        let started = Instant::now();
        for _ in 0..2 {
            let report = tokio_time::timeout(std_Duration::from_secs(5), arrivals.recv())
                .await
                .expect("a probe task reports")
                .expect("the channel is open");
            rungs.note(report, Instant::now());
        }
        let both_asked_at_once = started.elapsed() < std_Duration::from_millis(1800);
        let window = RECLAIM_WINDOW + std_Duration::from_secs(1);
        rungs.age_silence(first, window);
        rungs.age_silence(second, window);
        let later = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;

        let bound = beacon.is_some();
        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        rungs.finish().await;
        peer.close().await;
        drop((first_socket, second_socket));
        assert_eq!(asked, Held::Idle, "both silent rungs are asked at once");
        assert!(
            both_asked_at_once,
            "the two rungs were asked one after the other"
        );
        assert_eq!(
            later,
            Held::Claimed,
            "both silent rungs are passed and the free one is bound"
        );
        assert!(bound, "the free rung after the two silent ones is bound");
    });
}

/// One report of silence is one sample. A rung is passed as silent when two reports a window
/// apart said nothing, not when one report is read late: the reading stays fresh for a heal
/// tick, and a walk that reads it a window after its only report must still wait for the
/// second one.
#[test]
fn one_silent_report_is_not_a_window_of_silence_however_late_it_is_read() {
    use super::{RungRead, RungReport, RungWatch};
    use crate::lookup::ProbeAnswer;
    use crate::util::tuning::RECLAIM_WINDOW;

    let _guard = ::habilis_network_test_tracing::init();
    let (reports, _arrivals) = mpsc::unbounded_channel();
    let mut rungs = RungWatch::new(reports);
    let then = Instant::now();
    rungs.note(
        RungReport {
            port: 4242,
            answer: ProbeAnswer::NoAnswer,
            generation: 0,
        },
        then,
    );

    let late = then + RECLAIM_WINDOW + std_Duration::from_secs(1);
    assert_eq!(
        rungs.reading(4242, late),
        RungRead::Silent,
        "one report of silence passed the rung after the window: a sample is not a window"
    );
}

/// The end of a watch of silence is 1 event: the report that ends it gives the start of the watch,
/// and a later report of silence gives nothing.
#[test]
fn the_end_of_a_watch_of_silence_is_given_once() {
    use super::{RungReport, RungWatch};
    use crate::lookup::ProbeAnswer;
    use crate::util::tuning::RECLAIM_WINDOW;

    let _guard = ::habilis_network_test_tracing::init();
    let (reports, _arrivals) = mpsc::unbounded_channel();
    let mut rungs = RungWatch::new(reports);
    let silent = RungReport {
        port: 4242,
        answer: ProbeAnswer::NoAnswer,
        generation: 0,
    };
    let start = Instant::now();
    let end = start + RECLAIM_WINDOW;

    assert_eq!(
        rungs.note_watched(silent, start),
        None,
        "one report is a sample"
    );
    assert_eq!(
        rungs.note_watched(silent, end),
        Some(start),
        "the report a whole window later ends the watch"
    );
    assert_eq!(
        rungs.note_watched(silent, end + std_Duration::from_secs(1)),
        None,
        "the watch ended before this report"
    );
}

/// A probe that cannot dial reports silence only once the probe time is over, as a real silent rung
/// does. An unmeshed member reads the ladder on every report and asks a silent rung again, so an
/// instant report made it ask in a loop: thousands of probes and re-grafts a second in a loopback
/// round (habilis-network#94).
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
#[test]
fn a_probe_that_cannot_dial_reports_silence_after_the_probe_time() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::RungWatch;

        let params = public_params();
        let node = SecretKey::generate().public();
        beacon::set_blind_rung_probes(node, true);
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);

        let asked = Instant::now();
        rungs.ask(&params, node, 4343, true);
        let report = arrivals.recv().await.expect("the probe reports");
        let took = Instant::now().saturating_duration_since(asked);
        beacon::set_blind_rung_probes(node, false);
        rungs.finish().await;

        assert_eq!(
            report.answer,
            lookup::ProbeAnswer::NoAnswer,
            "a blind probe reads silence"
        );
        assert!(
            took >= tuning::RENDEZVOUS_PROBE,
            "a probe that cannot dial reported silence after {took:?}, before the probe time of {:?}",
            tuning::RENDEZVOUS_PROBE
        );
    });
}

/// A probe task that was given up can still report. Its report answers an ask that is over, and
/// it must not end the wait for the probe that replaced it: the loop would walk on an answer
/// that is older than the ask it waits for.
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
#[test]
fn the_late_report_of_a_probe_that_was_given_up_does_not_stop_its_replacement() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{RungRead, RungWatch};

        let params = public_params();
        let node = SecretKey::generate().public();
        beacon::set_blind_rung_probes(node, true);
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);
        let port = 4242;

        rungs.ask(&params, node, port, true);
        let old = arrivals.recv().await.expect("the first probe reports");
        rungs.expire_probes_in_flight();
        rungs.ask(&params, node, port, true);
        let new = arrivals.recv().await.expect("the second probe reports");

        let now = Instant::now();
        rungs.note(old, now);
        let waiting = rungs.waiting();
        let read = rungs.reading(port, now);
        rungs.note(new, now);
        let waiting_after = rungs.waiting();
        let read_after = rungs.reading(port, now);
        beacon::set_blind_rung_probes(node, false);

        assert!(
            waiting,
            "the late report of the first probe ended the wait for the second"
        );
        assert_eq!(
            read,
            RungRead::Unknown,
            "an answer older than the ask in flight was stored as fresh"
        );
        assert!(
            !waiting_after,
            "the report of the second probe ends its wait"
        );
        assert_eq!(
            read_after,
            RungRead::Silent,
            "a late report of a given-up probe does not stop its replacement"
        );
    });
}

/// A rung whose listener answered and gave no identity is not offered until the walk reads it as
/// ours again. A rung that said nothing is not offered either, and the walk admits it to the book
/// by itself: a host too loaded to answer holds our beacon on it all the same.
#[test]
fn a_refused_rung_is_not_offered_until_the_walk_reads_it_as_ours() {
    use super::{RungReport, RungWatch};
    use crate::lookup::ProbeAnswer;

    let _guard = ::habilis_network_test_tracing::init();
    let (reports, _arrivals) = mpsc::unbounded_channel();
    let mut rungs = RungWatch::new(reports);
    let port = 4242;
    let mut generation = 0;
    let mut note = |watch: &mut RungWatch, answer| {
        generation += 1;
        watch.note(
            RungReport {
                port,
                answer,
                generation,
            },
            Instant::now(),
        );
        watch.offered_rungs()
    };
    let no_rungs: Vec<u16> = Vec::new();

    assert_eq!(
        rungs.offered_rungs(),
        no_rungs,
        "a rung that nobody read is not offered"
    );
    rungs.clear_foreign(port);
    assert_eq!(
        rungs.offered_rungs(),
        vec![port],
        "a rung that the walk read as ours is offered"
    );
    assert_eq!(
        note(&mut rungs, ProbeAnswer::Refused),
        no_rungs,
        "a refusal takes the rung back"
    );
    assert_eq!(
        note(&mut rungs, ProbeAnswer::NoAnswer),
        no_rungs,
        "a report of no answer does not offer the rung"
    );
    rungs.clear_foreign(port);
    assert_eq!(
        rungs.offered_rungs(),
        vec![port],
        "the rung is offered once the walk reads it as ours again"
    );
    rungs.mark_foreign(port);
    assert_eq!(
        rungs.offered_rungs(),
        no_rungs,
        "a rung that the walk read as foreign is not offered"
    );
}

/// A report that comes after the report of a newer probe of the same rung says nothing new, and
/// it must not make the reading fresh again.
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
#[test]
fn an_old_report_does_not_make_a_newer_reading_fresh_again() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::RungWatch;

        let params = public_params();
        let node = SecretKey::generate().public();
        beacon::set_blind_rung_probes(node, true);
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);
        let port = 4242;

        rungs.ask(&params, node, port, true);
        let old = arrivals.recv().await.expect("the first probe reports");
        rungs.expire_probes_in_flight();
        rungs.ask(&params, node, port, true);
        let new = arrivals.recv().await.expect("the second probe reports");

        let first = Instant::now();
        rungs.note(new, first);
        rungs.note(old, first + std_Duration::from_secs(5));
        let stored = rungs
            .readings
            .get(&port)
            .expect("the reading of the second probe")
            .read_at;
        beacon::set_blind_rung_probes(node, false);

        assert_eq!(
            stored, first,
            "the report of the first probe moved the time of a newer reading"
        );
    });
}

/// A bind clears the readings: the ladder is ours now. The late report of a probe that was
/// given up must not bring an answer back from before the bind, after the probe that replaced
/// it has reported and the bind has cleared its reading.
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
#[test]
fn a_late_report_of_a_probe_that_was_given_up_does_not_come_back_after_a_bind() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{RungRead, RungWatch};

        let params = public_params();
        let node = SecretKey::generate().public();
        beacon::set_blind_rung_probes(node, true);
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);
        let port = 4242;

        rungs.ask(&params, node, port, true);
        let old = arrivals.recv().await.expect("the first probe reports");
        rungs.expire_probes_in_flight();
        rungs.ask(&params, node, port, true);
        let new = arrivals.recv().await.expect("the second probe reports");

        let now = Instant::now();
        rungs.note(new, now);
        rungs.forget();
        rungs.note(old, now);
        let read = rungs.reading(port, now);
        beacon::set_blind_rung_probes(node, false);

        assert_eq!(
            read,
            RungRead::Unknown,
            "an answer from before the bind was stored after it"
        );
    });
}

/// Two reports that said nothing, a window apart, pass the rung: the second one is the proof.
#[test]
fn two_silent_reports_a_window_apart_pass_the_rung() {
    use super::{RungRead, RungReport, RungWatch};
    use crate::lookup::ProbeAnswer;
    use crate::util::tuning::RECLAIM_WINDOW;

    let _guard = ::habilis_network_test_tracing::init();
    let (reports, _arrivals) = mpsc::unbounded_channel();
    let mut rungs = RungWatch::new(reports);
    let then = Instant::now();
    let report = RungReport {
        port: 4242,
        answer: ProbeAnswer::NoAnswer,
        generation: 0,
    };
    rungs.note(report, then);

    let again = then + RECLAIM_WINDOW + std_Duration::from_secs(1);
    rungs.note(report, again);

    assert_eq!(
        rungs.reading(4242, again),
        RungRead::SilentLongEnough,
        "two silent reports a window apart pass the rung"
    );
}

/// A reading in the map is used, not asked for again: a rung that answered as ours is a
/// holder, whatever its next probe would say, and a rung that answered as foreign is passed
/// at once. This is the fact that the lower-rung check of a holder leaves for the walk after
/// its shed.
#[test]
fn a_fresh_reading_in_the_map_is_read_without_asking_again() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{Held, RungReport, RungWatch, walk_ladder};
        use crate::lookup::ProbeAnswer;

        let (silent, ports) = ladder_of_two();
        let first = ports[0];
        let mut params = public_params();
        params.bind_ports = ports;
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        let mut rungs = RungWatch::detached();
        let now = Instant::now();

        rungs.note(
            RungReport {
                port: first,
                answer: ProbeAnswer::Ours,
                generation: 0,
            },
            now,
        );
        let on_ours = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;
        rungs.note(
            RungReport {
                port: first,
                answer: ProbeAnswer::Foreign,
                generation: 0,
            },
            now,
        );
        let on_foreign = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        drop(silent);
        assert_eq!(
            on_ours,
            Held::Rival,
            "a rung that answered as ours is a holder"
        );
        assert_eq!(
            on_foreign,
            Held::Claimed,
            "a foreign rung is passed at once"
        );
    });
}

/// Every rung of the ladder is held by another process: the walk says so, and does not stay
/// "idle" as it does while a probe is out. A member that cannot serve the rendezvous and
/// cannot reach one is in a state that the loop must be able to report.
#[test]
fn a_walk_that_reads_every_rung_as_taken_says_so() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{Held, RungReport, RungWatch, walk_ladder};
        use crate::lookup::ProbeAnswer;

        let (first_socket, first_ports) = ladder_of_two();
        let (second_socket, second_ports) = ladder_of_two();
        let (first, second) = (first_ports[0], second_ports[0]);
        let mut params = public_params();
        params.bind_ports = vec![first, second];
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        let mut rungs = RungWatch::detached();
        let now = Instant::now();
        for port in [first, second] {
            rungs.note(
                RungReport {
                    port,
                    answer: ProbeAnswer::Foreign,
                    generation: 0,
                },
                now,
            );
        }

        let walked = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;

        let bound = beacon.is_some();
        peer.close().await;
        drop((first_socket, second_socket));
        assert_eq!(
            walked,
            Held::NoRung,
            "a ladder that is taken whole is not a walk that waits for a probe"
        );
        assert!(!bound, "the walk is not bound when every rung is taken");
    });
}

/// The walk of a claim tick does not wait for a rung that does not answer. The caller is the
/// event loop, and a silent rung held it for a second at every tick (three and a half
/// before the walk made one attempt): the members that hold no beacon, all of them, paid it.
#[test]
fn the_walk_of_a_claim_tick_returns_at_once_on_a_rung_that_says_nothing() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{Held, RungWatch, walk_ladder};

        let (silent, ports) = ladder_of_two();
        let mut params = public_params();
        params.bind_ports = ports;
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;

        let mut rungs = RungWatch::detached();
        let started = Instant::now();
        let held = walk_ladder(
            &params,
            &peer,
            &book,
            &mut beacon,
            None,
            &mut probe,
            &mut rungs,
        )
        .await;
        let took = started.elapsed();

        if let Some(bound) = beacon.take() {
            bound.shed_and_wait().await;
        }
        rungs.finish().await;
        peer.close().await;
        drop(silent);
        assert_eq!(held, Held::Idle, "a silent rung binds nothing in one walk");
        assert!(
            took < std_Duration::from_millis(100),
            "the walk of a claim tick waited {took:?} for a rung that says nothing"
        );
    });
}

/// A free rung is claimed, and a taken rung of our own mesh is read as a holder that is not us,
/// not as `false`, which means "nothing happened".
#[test]
fn a_walk_that_reads_a_holder_of_our_mesh_says_so() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{Held, claim};

        let port = testing::free_udp_port();
        let mut params = public_params();
        params.bind_ports = vec![port];

        let first = loopback_endpoint().await;
        let first_book = lookup::address_book(&first);
        let mut first_beacon = None;
        let mut first_probe = None;
        let claimed = claim::ensure_holder(
            &params,
            &first,
            &first_book,
            &mut first_beacon,
            None,
            &mut first_probe,
        )
        .await;

        let second = loopback_endpoint().await;
        let second_book = lookup::address_book(&second);
        let mut second_beacon = None;
        let mut second_probe = None;
        let read = claim::ensure_holder(
            &params,
            &second,
            &second_book,
            &mut second_beacon,
            None,
            &mut second_probe,
        )
        .await;
        let held_again = claim::ensure_holder(
            &params,
            &first,
            &first_book,
            &mut first_beacon,
            None,
            &mut first_probe,
        )
        .await;

        if let Some(held) = first_beacon.take() {
            held.shed_and_wait().await;
        }
        first.close().await;
        second.close().await;
        assert_eq!(claimed, Held::Claimed, "a free rung is claimed");
        assert_eq!(read, Held::Rival, "a taken rung of our mesh is a holder");
        assert!(second_beacon.is_none(), "and it is not claimed");
        assert_eq!(held_again, Held::Idle, "a held beacon changes nothing");
    });
}

#[test]
fn the_holder_with_the_lower_member_id_keeps_the_beacon() {
    let _guard = ::habilis_network_test_tracing::init();
    let first = SecretKey::generate().public();
    let second = SecretKey::generate().public();
    let (low, high) = if first < second {
        (first, second)
    } else {
        (second, first)
    };

    let contest = |own, rival| Contest { own, rival }.own_yields();
    assert!(contest(high, low), "the higher id yields to the lower");
    assert!(!contest(low, high), "the lower id keeps the beacon");
    assert!(!contest(low, low), "an id never yields to itself");
}

/// A real endpoint that touches nothing: `LookupOpts::loopback` binds
/// 127.0.0.1 with relay, mDNS, DHT and the portmapper all off, so these
/// tests make zero external network calls.
async fn loopback_endpoint() -> Endpoint {
    lookup::build_endpoint(
        &LookupOpts::loopback(),
        None,
        None,
        Vec::new(),
        lookup::TransportHandles::default(),
    )
    .await
    .expect("loopback endpoint")
}

/// An ask before a claim, of a member that is not there.
fn ask_before_claim() -> super::Ask {
    super::Ask {
        purpose: ProbePurpose::BeforeClaim,
        state: lookup::Generation::next(),
    }
}

/// An ask of a holder that is not there.
fn ask_of_holder() -> super::Ask {
    super::Ask {
        purpose: ProbePurpose::OfHolder,
        state: lookup::Generation::next(),
    }
}

/// A probe wrapped around a channel we drive by hand. The endpoint is
/// real but inert, because `RivalProbe` retains one so a departure can
/// close it, and these tests are about the slot, not the dial.
async fn probe_for(rx: oneshot::Receiver<WhoAnswer>) -> (RivalProbe, Endpoint) {
    let endpoint = loopback_endpoint().await;
    let probe = RivalProbe {
        rx,
        task: n0future_task::spawn(future::pending()),
        endpoints: vec![endpoint.clone()],
        cancel: None,
        ask: ask_before_claim(),
        asked_at: Instant::now(),
        void: false,
        closed: None,
    };
    (probe, endpoint)
}

/// A beacon holding `endpoint`, whose co-host task is already finished —
/// the "dead beacon" `releasable` is meant to clear.
async fn dead_beacon(endpoint: Endpoint) -> Rendezvous {
    let task = n0future_task::spawn(async {});
    // Let it finish, so `task.is_finished()` is true below.
    for _ in 0..100 {
        if task.is_finished() {
            break;
        }
        tokio_task::yield_now().await;
    }
    assert!(task.is_finished(), "the co-host task should have ended");
    Rendezvous {
        task,
        monitor: None,
        endpoint,
        arrivals: mpsc::channel(1).1,
        released: false,
        republished: 0,
        contest: super::HolderContest::default(),
        generation: lookup::Generation::next(),
        doors: None,
    }
}

/// Params for the public probe-before-claim path: no `bind_ports` (so
/// `ensure` takes the public branch) and all-off lookups (so nothing
/// leaves the machine).
fn public_params() -> RendezvousParams {
    let secret = SecretKey::generate();
    let id = secret.public();
    RendezvousParams {
        doors: DoorPlan::none(),
        topic_id: TopicId::from_bytes([7u8; 32]),
        secret,
        bind_ports: Vec::new(),
        id,
        lookups: LookupOpts::loopback(),
        bind_options: TransportOpts::default(),
        relay_transport: PayloadPath::DirectOnly,
        bootstrap_relay: None,
        rung_tx: mpsc::unbounded_channel().0,
        beacon_begun: BeaconBegun::default(),
    }
}

/// Give a spawned close a chance to run, without pinning a duration the
/// scheduler has to honour.
async fn settle(endpoint: &Endpoint) {
    for _ in 0..200 {
        if endpoint.is_closed() {
            return;
        }
        tokio_time::sleep(std_Duration::from_millis(10)).await;
    }
}

/// **The holder of a public mesh with no relay can still ask.** The ask has no relay rung to name
/// there, so it goes by the bare id through the lookups of the mesh (DHT or mDNS), as the probe
/// before a claim does. Without a relay and without a lookup that can resolve the id there is no
/// way to ask, and the holder asks nothing.
#[test]
fn a_holder_asks_by_the_bare_id_when_a_lookup_can_resolve_it() {
    use std::str::FromStr as _;
    let relay = iroh::RelayUrl::from_str("http://127.0.0.1:1/").expect("a literal relay URL");
    let no_relay = RelayChoice::Disabled;
    let dht = LookupOpts::new(no_relay.clone()).dht(true);
    let mdns = LookupOpts::new(no_relay.clone()).mdns(true);
    assert!(
        super::holder_can_ask(Some(&relay), &LookupOpts::loopback()),
        "a holder with a relay rung asks on it"
    );
    assert!(
        super::holder_can_ask(None, &dht),
        "a holder with no relay and the DHT lookup asks by the bare id"
    );
    assert!(
        !super::holder_can_ask(None, &mdns),
        "a holder with no relay and the mDNS lookup reads no record: it asks nothing"
    );
    assert!(
        !super::holder_can_ask(None, &LookupOpts::new(no_relay)),
        "a holder with no relay and no lookup has nothing to ask"
    );
}

/// **The prober of a holder reaches off this host and wires no lookup.** The ask of a holder with no
/// relay dials an address of another host, so its prober must not be a loopback endpoint. The reach of
/// the endpoint comes from the lookups of the mesh (the DHT here), and it resolves nothing, so it wires
/// no lookup of its own: a DHT client for each ask is a bootstrap of the public DHT every 15 s. Both
/// halves are asserted, so that a change cannot trade one for the other.
#[test]
fn the_prober_of_a_holder_reaches_off_this_host_and_wires_no_lookup() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let mut params = public_params();
        params.lookups = LookupOpts::new(RelayChoice::Disabled).dht(true);

        let prober = super::build_prober(&params, ProbePurpose::OfHolder)
            .await
            .expect("a prober");

        let sockets = prober.bound_sockets();
        assert!(
            sockets.iter().any(|socket| !socket.ip().is_loopback()),
            "the prober of a holder is bound to loopback only ({sockets:?}): it can dial no other host"
        );
        let wired = prober.address_lookup().expect("an open endpoint").len();
        assert_eq!(wired, 0, "the prober of a holder wired {wired} lookups");
        prober.close().await;
    });
}

/// **A holder reads who else serves its id from the record.** An address of the record that the
/// beacon of the holder does not have belongs to another beacon of the id, and the holder dials it.
/// A record of its own addresses, or no record, names nobody.
#[test]
fn a_holder_dials_only_an_address_of_the_record_that_is_not_its_own() {
    let mine = net::SocketAddr::from(([127, 0, 0, 1], 4001));
    let other = net::SocketAddr::from(([127, 0, 0, 1], 4002));
    let own: BTreeSet<iroh::TransportAddr> = BTreeSet::from([iroh::TransportAddr::Ip(mine)]);
    assert!(
        super::foreign_addresses(&[iroh::TransportAddr::Ip(mine)], &own).is_empty(),
        "a record of its own address names nobody"
    );
    assert!(
        super::foreign_addresses(&[], &own).is_empty(),
        "no record names nobody"
    );
    assert_eq!(
        super::foreign_addresses(
            &[
                iroh::TransportAddr::Ip(mine),
                iroh::TransportAddr::Ip(other)
            ],
            &own
        ),
        vec![iroh::TransportAddr::Ip(other)],
        "an address that is not its own is dialed, and its own is not"
    );
}

/// With no relay rung and no lookup the probe of the holder is not started, and nothing is built.
#[test]
fn the_probe_of_a_holder_with_nothing_to_dial_is_not_started() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let params = public_params();
        let probe = super::spawn_holder_probe(
            &params,
            SecretKey::generate().public(),
            ask_of_holder(),
            BTreeSet::new(),
            AddressLookupServices::default(),
        )
        .await;
        assert!(probe.is_none(), "no relay rung and no lookup: no probe");
    });
}

/// **What the record says to a holder.** No record is `Unknown`, a record of its own addresses is
/// `Ours`, and an address that is not its own is the one to dial.
#[test]
fn a_holder_that_reads_no_record_hears_unknown_and_not_ours() {
    let mine = net::SocketAddr::from(([127, 0, 0, 1], 4001));
    let other = net::SocketAddr::from(([127, 0, 0, 1], 4002));
    let own: BTreeSet<iroh::TransportAddr> = BTreeSet::from([iroh::TransportAddr::Ip(mine)]);
    assert_eq!(
        super::record_verdict(None, &own),
        Err(WhoAnswer::Unknown(Cause::NoRecord)),
        "a read that came with no record is not an answer of the holder"
    );
    assert_eq!(
        super::record_verdict(Some(vec![iroh::TransportAddr::Ip(mine)]), &own),
        Err(WhoAnswer::Ours),
        "a record of its own addresses names nobody else"
    );
    assert_eq!(
        super::record_verdict(
            Some(vec![
                iroh::TransportAddr::Ip(mine),
                iroh::TransportAddr::Ip(other)
            ]),
            &own
        ),
        Ok(vec![iroh::TransportAddr::Ip(other)]),
        "an address that is not its own is dialed"
    );
}

/// **A holder dials, and a probe before a claim resolves.** The role of the prober says which: a
/// `Dialer` wires no lookup, a `Peer` keeps the lookups of the mesh. A change that made every prober a
/// `Dialer` would leave the probe before a claim nothing to resolve the id with, and a joiner would
/// read every rendezvous as free.
#[test]
fn the_role_of_a_prober_follows_the_purpose_of_its_probe() {
    assert_eq!(
        super::prober_role(ProbePurpose::OfHolder),
        EndpointRole::Dialer,
        "the probe of a holder dials an address that it names"
    );
    assert_eq!(
        super::prober_role(ProbePurpose::BeforeClaim),
        EndpointRole::Peer,
        "the probe before a claim has no address to dial: it resolves the id"
    );
}

/// One record in place of the DHT: the lookup of a test, with no network.
#[cfg(all(feature = "host", feature = "dht"))]
#[derive(Debug)]
struct OneRecord {
    addresses: Vec<iroh::TransportAddr>,
}

#[cfg(all(feature = "host", feature = "dht"))]
impl AddressLookup for OneRecord {
    fn resolve(&self, endpoint_id: EndpointId) -> Option<BoxStream<Result<Item, LookupError>>> {
        let data = EndpointData::new(self.addresses.clone());
        let info = EndpointInfo::from_parts(endpoint_id, data);
        // The provenance that the DHT lookup puts on its items.
        let item = Item::new(info, "pkarr", None);
        Some(Box::pin(stream::once(Ok(item))))
    }
}

/// A record that the DHT reads slowly: the lookup of a test that answers once, after `delay`, with
/// the provenance that the DHT lookup puts on its items.
#[cfg(all(feature = "host", feature = "dht"))]
#[derive(Debug)]
struct SlowRecord {
    delay: std_Duration,
    addresses: Vec<iroh::TransportAddr>,
}

#[cfg(all(feature = "host", feature = "dht"))]
impl AddressLookup for SlowRecord {
    fn resolve(&self, endpoint_id: EndpointId) -> Option<BoxStream<Result<Item, LookupError>>> {
        let data = EndpointData::new(self.addresses.clone());
        let info = EndpointInfo::from_parts(endpoint_id, data);
        let item = Item::new(info, "pkarr", None);
        let delay = self.delay;
        Some(Box::pin(stream::once_future(async move {
            tokio_time::sleep(delay).await;
            Ok(item)
        })))
    }
}

/// The answer of a holder whose read of the record of its own addresses ends after `delay`.
#[cfg(all(feature = "host", feature = "dht"))]
async fn answer_of_a_record_read_after(delay: std_Duration) -> (ProbePurpose, WhoAnswer) {
    let mut params = public_params();
    params.lookups = LookupOpts::new(RelayChoice::Disabled).dht(true);
    let own: BTreeSet<iroh::TransportAddr> = BTreeSet::from([iroh::TransportAddr::Ip(
        net::SocketAddr::from(([127, 0, 0, 1], 4001)),
    )]);
    let services = AddressLookupServices::default();
    services.add(SlowRecord {
        delay,
        addresses: own.iter().cloned().collect(),
    });
    let probe = super::spawn_holder_probe(
        &params,
        SecretKey::generate().public(),
        ask_of_holder(),
        own,
        services,
    )
    .await
    .expect("a probe");
    super::probe_outcome_closed(&mut Some(probe))
        .await
        .into_parts()
}

/// **A DHT read that ends after the old budget of 5 s is still the answer of the record.** A holder
/// of a mesh with no relay reads the record of the id in the DHT. In the field the get of a member
/// ended in 4.4 to 4.8 s when it ended at all, and 14 of 17 gets of one run did not end in 5 s: each
/// was cut and heard as `Unknown(NoRecord)`, as if the record did not exist, and the holder that
/// read nothing for 4 minutes never saw the rival that served the same id. The read of the record
/// has a budget of its own, so a get of 6 s, and one of 9 s, answer.
#[cfg(all(feature = "host", feature = "dht"))]
#[test]
fn a_holder_whose_record_read_ends_after_6_s_hears_the_record_and_not_unknown() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        for seconds in [6, 9] {
            let (purpose, answer) =
                answer_of_a_record_read_after(std_Duration::from_secs(seconds)).await;
            assert_eq!(
                purpose,
                ProbePurpose::OfHolder,
                "the probe of a holder answers for a holder"
            );
            assert_eq!(
                answer,
                WhoAnswer::Ours,
                "a get that ends in {seconds} s names the record of its own addresses, and is not cut as no record"
            );
        }
    });
}

/// **A read that ends after the budget of the DHT is still cut.** The read has 10 s of the 12 s of
/// the probe, and a get of 11 s is no answer: the holder hears `Unknown(NoRecord)`, as it does for a
/// record that is not there, and the probe is over before the next heal tick.
#[cfg(all(feature = "host", feature = "dht"))]
#[test]
fn a_holder_whose_record_read_ends_after_11_s_hears_unknown() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (_, answer) = answer_of_a_record_read_after(std_Duration::from_secs(11)).await;
        assert_eq!(
            answer,
            WhoAnswer::Unknown(Cause::NoRecord),
            "a get that ends after the read wait of the probe is cut"
        );
    });
}

/// **An ask ends when 2 times are over.** The whole ask has its budget from the start, and the holder has
/// [`tuning::HOLDER_ANSWER`] for its answer from the connection of the relay. So a relay that connects soon costs no
/// time, and one that connects late takes none from the holder.
#[test]
fn an_ask_gives_the_holder_its_time_and_costs_a_fast_relay_nothing() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        tokio_time::pause();
        let ends_after = async |connects_in: Option<u64>| {
            let started = tokio_time::Instant::now();
            let relay_connects = async {
                match connects_in {
                    Some(millis) => tokio_time::sleep(std_Duration::from_millis(millis)).await,
                    None => future::pending().await,
                }
            };
            beacon_who::budget_ends(relay_connects, tuning::HEAL_PROBE).await;
            started.elapsed().as_millis()
        };
        for (connects_in, ends) in [
            (Some(0), 5_000),
            (Some(300), 5_000),
            (Some(1_000), 5_000),
            (Some(1_300), 5_300),
            (Some(4_900), 8_900),
            (None, 5_000),
        ] {
            let took = ends_after(connects_in).await;
            assert!(
                took.abs_diff(ends) <= 2,
                "an ask with a relay that connects after {connects_in:?} ms ends after {took} ms, not {ends}"
            );
        }
    });
}

/// **The budgets of a probe follow what it reads.** The ask of an address keeps the 5 s of
/// `HEAL_PROBE`. The read of a record in the DHT has 12 s, and both stay under one heal tick, so at
/// most one probe is outstanding when a test shortens the cadence.
#[test]
fn the_budget_of_a_probe_follows_what_it_reads_and_stays_under_a_heal_tick() {
    let record = rival_probe::Dial::Record {
        id: SecretKey::generate().public(),
        own: BTreeSet::new(),
        services: AddressLookupServices::default(),
    };
    let address = rival_probe::Dial::At(iroh::EndpointAddr::new(SecretKey::generate().public()));
    let heal = tuning::heal_interval();
    assert_eq!(
        rival_probe::probe_budget(&address),
        tuning::HEAL_PROBE.min(heal),
        "the ask of an address keeps the budget of a heal probe"
    );
    assert_eq!(
        rival_probe::probe_budget(&record),
        tuning::DHT_HOLDER_PROBE.min(heal),
        "the read of a record has the budget of the DHT"
    );
    assert!(
        rival_probe::probe_budget(&record) <= heal,
        "a probe is over before the next heal tick"
    );
}

/// **A holder that reads only its own addresses binds no prober.** The ask of a holder with no relay
/// reads the record first. A record of its own addresses names nobody else: the answer is `Ours`
/// and nothing is dialed, so a throwaway endpoint for it is a bind and a close for nothing, each 15 s.
#[cfg(all(feature = "host", feature = "dht"))]
#[test]
fn a_holder_that_reads_only_its_own_addresses_binds_no_prober() {
    let (capture, _guard) = testing::LogCapture::start(tracing::Level::INFO);
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let mut params = public_params();
        params.lookups = LookupOpts::new(RelayChoice::Disabled).dht(true);
        let own: BTreeSet<iroh::TransportAddr> = BTreeSet::from([iroh::TransportAddr::Ip(
            net::SocketAddr::from(([127, 0, 0, 1], 4001)),
        )]);
        let services = AddressLookupServices::default();
        services.add(OneRecord {
            addresses: own.iter().cloned().collect(),
        });
        let probe = super::spawn_holder_probe(
            &params,
            SecretKey::generate().public(),
            ask_of_holder(),
            own,
            services,
        )
        .await
        .expect("a probe");

        let (purpose, answer) = super::probe_outcome_closed(&mut Some(probe))
            .await
            .into_parts();

        assert_eq!(
            purpose,
            ProbePurpose::OfHolder,
            "the probe of a holder answers for a holder"
        );
        assert_eq!(answer, WhoAnswer::Ours, "a record of its own addresses");
        let logs = capture.text();
        assert!(
            !logs.contains("role=\"dialer\""),
            "the ask bound a prober endpoint for a record that names nobody else: {logs}"
        );
    });
}

/// **A dropped probe that reads a record closes the prober that its task bound.** The probe holds no
/// handle to that endpoint: the task binds it after the read, for a foreign address, and the drop of
/// the probe only cancels the task, which closes the endpoint itself. A prober that is dropped open
/// makes iroh log an ungraceful-abort error, which the guard of the test refuses. The foreign address
/// is a loopback socket that never answers, so the task is in the middle of its dial when the probe
/// drops.
#[cfg(all(feature = "host", feature = "dht"))]
#[test]
fn a_dropped_record_probe_closes_the_prober_that_its_task_bound() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let silent =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback socket");
        let foreign: net::SocketAddr = silent.local_addr().expect("its address");
        let mut params = public_params();
        params.lookups = LookupOpts::new(RelayChoice::Disabled).dht(true);
        let own: BTreeSet<iroh::TransportAddr> = BTreeSet::from([iroh::TransportAddr::Ip(
            net::SocketAddr::from(([127, 0, 0, 1], 4001)),
        )]);
        let services = AddressLookupServices::default();
        services.add(OneRecord {
            addresses: vec![iroh::TransportAddr::Ip(foreign)],
        });
        let probe = super::spawn_holder_probe(
            &params,
            SecretKey::generate().public(),
            ask_of_holder(),
            own,
            services,
        )
        .await
        .expect("a probe");
        // The task reads the record, binds its prober and dials the address that does not answer.
        tokio_time::sleep(std_Duration::from_millis(600)).await;

        drop(probe);

        // A close in the middle of a handshake drains for about 3 s.
        tokio_time::sleep(std_Duration::from_millis(4500)).await;
    });
}

/// A probe that is dropped, not asked to close, is what a crash leaves: the loop is aborted and
/// its slot drops the probe. The prober endpoint must still close.
#[test]
fn a_dropped_rival_probe_closes_its_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let silent =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback socket");
        let mut params = public_params();
        params.bind_ports = vec![silent.local_addr().expect("its address").port()];
        let probe = spawn_rival_probe(&params, SecretKey::generate().public(), ask_before_claim())
            .await
            .expect("a probe with a rung to dial");
        let prober = probe.endpoints.first().cloned().expect("the probe dials");
        tokio_time::sleep(std_Duration::from_millis(200)).await;

        drop(probe);

        // A close in the middle of a handshake drains for about 3 s, as in the test above.
        for _ in 0..600 {
            if prober.is_closed() {
                break;
            }
            tokio_time::sleep(std_Duration::from_millis(10)).await;
        }
        assert!(
            prober.is_closed(),
            "a dropped probe left its endpoint open; its last handle logs the ungraceful-abort error"
        );
    });
}

/// A ladder probe has a prober for each busy rung, and a probe that is dropped closes every one.
#[test]
fn a_dropped_ladder_probe_closes_the_prober_of_every_busy_rung() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let silent: Vec<_> = (0..2)
            .map(|_| {
                net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0))
                    .expect("a silent loopback socket")
            })
            .collect();
        let mut params = public_params();
        let mut silent_ports: Vec<u16> = Vec::new();
        for socket in &silent {
            let address: net::SocketAddr = socket.local_addr().expect("its address");
            silent_ports.push(address.port());
        }
        params.bind_ports = silent_ports;
        let probe = spawn_rival_probe(&params, SecretKey::generate().public(), ask_before_claim())
            .await
            .expect("a probe with rungs to dial");
        let probers = probe.endpoints.clone();
        assert_eq!(probers.len(), 2, "one prober for each busy rung");
        tokio_time::sleep(std_Duration::from_millis(200)).await;

        drop(probe);

        for _ in 0..600 {
            if probers.iter().all(Endpoint::is_closed) {
                break;
            }
            tokio_time::sleep(std_Duration::from_millis(10)).await;
        }
        assert!(
            probers.iter().all(Endpoint::is_closed),
            "a dropped ladder probe left a prober open"
        );
    });
}

/// A ladder that nobody holds is free at once: there is no listener to ask, and no prober to build.
#[test]
fn the_rival_probe_of_a_free_ladder_reads_free_at_once() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (squat, ports) = ladder_of_two();
        drop(squat);
        let mut params = public_params();
        params.bind_ports = ports;
        let mut probe =
            spawn_rival_probe(&params, SecretKey::generate().public(), ask_before_claim()).await;
        let started = Instant::now();
        let verdict = n0future_time::timeout(
            std_Duration::from_secs(5),
            rival_probe::probe_verdict(&mut probe),
        )
        .await;
        assert!(matches!(verdict, Ok(false)), "a free ladder: {verdict:?}");
        assert!(
            started.elapsed() < std_Duration::from_millis(500),
            "a free ladder took {:?} to read",
            started.elapsed()
        );
    });
}

/// The same for a beacon that is dropped: the aborted loop drops it with no `shed`.
#[test]
fn a_dropped_beacon_closes_its_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let endpoint = loopback_endpoint().await;
        let beacon = dead_beacon(endpoint.clone()).await;

        drop(beacon);

        settle(&endpoint).await;
        assert!(
            endpoint.is_closed(),
            "a dropped beacon left its endpoint open; its last handle logs the ungraceful-abort error"
        );
    });
}

/// Regression for `Endpoint dropped without calling Endpoint::close` on
/// every Ctrl-C that landed mid-probe. A probe still in its handshake has
/// sent a close frame nobody will acknowledge, so iroh's close waits out
/// the QUIC drain (about 3s) before it finishes. A budget shorter than that
/// abandoned the endpoint half-closed, and its drop logged the error.
#[test]
fn abort_and_close_waits_out_a_probe_mid_handshake() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        // Bound and never read: the handshake's packets vanish without an
        // answer, as they do into a relay rung nobody serves.
        let silent =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback socket");
        let mut params = public_params();
        params.bind_ports = vec![silent.local_addr().expect("its address").port()];
        let probe = spawn_rival_probe(&params, SecretKey::generate().public(), ask_before_claim())
            .await
            .expect("a probe with a rung to dial");
        let prober = probe.endpoints.first().cloned().expect("the probe dials");
        // Let the handshake start, so there is a connection to drain.
        tokio_time::sleep(std_Duration::from_millis(200)).await;

        probe.abort_and_close().await;

        assert!(
            prober.is_closed(),
            "abort_and_close returned with the probe endpoint still open; its drop logs the ungraceful-abort error"
        );
    });
}

/// The other half of the same error: the probe's dial ran out on its own
/// and its task was already closing the endpoint when the departure came.
/// Aborting the task there cut that close short, and a second `close()`
/// returns at once while one is in flight, so nothing finished it.
#[test]
fn abort_and_close_lets_a_probe_finish_closing_its_own_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let silent =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback socket");
        let silent_socket = silent.local_addr().expect("its address");
        let target =
            iroh::EndpointAddr::new(SecretKey::generate().public()).with_ip_addr(silent_socket);
        let prober = loopback_endpoint().await;
        let dialer = prober.clone();
        let task = n0future_task::spawn(async move {
            // The dial gives up almost at once, leaving a handshake to drain,
            // and the task moves on to its own close, as the real one does.
            lookup::probe_connect(&dialer, target, std_Duration::from_millis(200)).await;
            dialer.close().await;
        });
        tokio_time::sleep(std_Duration::from_millis(400)).await;
        let probe = RivalProbe {
            rx: oneshot::channel().1,
            task,
            endpoints: vec![prober.clone()],
            cancel: None,
            ask: ask_before_claim(),
            asked_at: Instant::now(),
            void: false,
            closed: None,
        };

        probe.abort_and_close().await;

        assert!(
            prober.is_closed(),
            "abort_and_close cut the probe's own close short; its drop logs the ungraceful-abort error"
        );
    });
}

/// Regression for `Endpoint dropped without calling Endpoint::close` on a
/// departure while the relay monitor re-walks the ladder: the walk probes
/// each rung on an endpoint of its own, and aborting the monitor mid-walk
/// dropped that endpoint open. Relay-less, the monitor walks at once.
#[cfg(feature = "host")]
#[test]
fn shed_and_wait_mid_rewalk_closes_the_monitor_probe_endpoint() {
    let _guard = ::habilis_network_test_tracing::init();
    let (_silent, rung) = testing::silent_relay_rung();

    let errors = testing::errors_through_runtime_drop(async {
        let endpoint = loopback_endpoint().await;
        let monitor = lookup::spawn_relay_monitor(
            endpoint.clone(),
            vec![rung],
            mpsc::unbounded_channel().0,
            None,
            lookup::Generation::next(),
        );
        // Let the walk bind its probe and start waiting for the relay.
        tokio_time::sleep(std_Duration::from_millis(200)).await;
        let rendezvous = Rendezvous {
            task: n0future_task::spawn(future::pending()),
            monitor: Some(monitor),
            endpoint,
            arrivals: mpsc::channel(1).1,
            released: false,
            republished: 0,
            contest: super::HolderContest::default(),
            generation: lookup::Generation::next(),
            doors: None,
        };

        rendezvous.shed_and_wait().await;
    });

    assert!(
        !errors.contains("Endpoint dropped without calling"),
        "the relay monitor's probe endpoint reached its drop open:\n{errors}"
    );
}

/// Regression for `Endpoint dropped without calling Endpoint::close` at the end of a short run.
/// The read of a busy rung at setup binds one throwaway endpoint per busy rung. A rung that says
/// nothing makes its close take seconds, so a run that ends before it finishes drops the endpoint
/// open with the runtime. The read hands the closes to the caller, and the end of the run waits.
#[cfg(feature = "host")]
#[test]
fn reading_a_busy_rung_at_setup_leaves_no_endpoint_open_when_the_runtime_drops() {
    let _guard = ::habilis_network_test_tracing::init();
    let (_silent, ports) = ladder_of_two();
    let mut params = public_params();
    params.bind_ports = ports;

    let errors = testing::errors_through_runtime_drop(async {
        let reads = super::read_busy_rungs(&params, std_Duration::from_millis(250)).await;
        assert_eq!(reads.answers.len(), 1, "the one busy rung was read");
        // what the end of the run does with the closes
        for closed in reads.closes {
            let _ = closed.await;
        }
    });

    assert!(
        !errors.contains("Endpoint dropped without calling"),
        "the endpoint that read the busy rung reached its drop open:\n{errors}"
    );
}

/// A rung probe dials a silent rung for `RENDEZVOUS_PROBE`, then closes its endpoint, which takes
/// seconds more, and longer on a loaded host. The wait of the end of the run used one fixed total
/// for all the probes, and past it the probe was left running: the runtime drop then took its
/// endpoint down open, and iroh logged `Endpoint dropped without calling Endpoint::close`. The
/// close is slower here than that total, and the wait must still end after it. The task stands
/// for the probe, and its flag for the closed endpoint.
#[test]
fn the_end_of_the_run_waits_for_a_rung_probe_whose_close_is_slower_than_a_fixed_total() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        tokio_time::pause();
        let (reports, _reports_rx) = mpsc::unbounded_channel();
        let mut rungs = super::RungWatch::new(reports);
        // The test and the task that stands for the slow close read the same flag.
        let closed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&closed);
        rungs.tasks.push(task::spawn(async move {
            tokio_time::sleep(
                tuning::RENDEZVOUS_PROBE + tuning::RENDEZVOUS_CLOSE + std_Duration::from_secs(2),
            )
            .await;
            flag.store(true, Ordering::SeqCst);
        }));

        rungs.finish().await;

        assert!(
            closed.load(Ordering::SeqCst),
            "the end of the run left a rung probe running, with its endpoint open"
        );
    });
}

/// The control of the test above: a ladder with no busy rung binds no endpoint to read, so the
/// runtime drop finds none open.
#[cfg(feature = "host")]
#[test]
fn reading_a_ladder_with_no_busy_rung_leaves_no_endpoint_open_when_the_runtime_drops() {
    let _guard = ::habilis_network_test_tracing::init();
    let (silent, ports) = ladder_of_two();
    drop(silent);
    let mut params = public_params();
    params.bind_ports = ports;

    let errors = testing::errors_through_runtime_drop(async {
        let reads = super::read_busy_rungs(&params, std_Duration::from_millis(250)).await;
        assert!(
            reads.answers.is_empty(),
            "no rung is busy, so none was read"
        );
        assert!(reads.closes.is_empty(), "no prober was bound");
    });

    assert!(
        !errors.contains("Endpoint dropped without calling"),
        "an endpoint reached its drop open:\n{errors}"
    );
}

/// A holder dials its own beacon, and the endpoint tries every address that it knows for the id:
/// a rung that it did not bind can be held by an endpoint of another identity, which fails the
/// dial as a whole. The mesh registers the whole ladder at start, when no rung is busy yet, so
/// the claim leaves the endpoint knowing the rung that the beacon bound and no other.
#[test]
fn a_claim_leaves_the_endpoint_knowing_only_the_rung_it_bound() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let rungs: Vec<u16> = (0..3).map(|_| testing::free_udp_port()).collect();
        let mut params = public_params();
        params.bind_ports = rungs.clone();
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        setup::register_rendezvous(&book, &params, &[]);
        peer.add_endpoint_addr(rendezvous_addr(&params).expect("the ladder"))
            .await
            .expect("the endpoint takes the ladder");
        let mut beacon = None;

        let claimed = claim::claim(&params, &peer, &book, &mut beacon).await;

        let held_rung = beacon.as_ref().and_then(|held| held.rung_in(&rungs));
        let on = held_rung.map(|index| rungs[index]);
        let known: Vec<u16> = peer
            .remote_info(params.id)
            .await
            .map(|info| {
                info.addrs()
                    .filter_map(|info| {
                        if let iroh::TransportAddr::Ip(socket) = info.addr() {
                            Some(socket.port())
                        } else {
                            None
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        let entry = book
            .info_of(params.id)
            .expect("an entry")
            .into_endpoint_addr();
        let booked: Vec<u16> = entry.ip_addrs().map(net::SocketAddr::port).collect();
        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        assert!(claimed, "a free rung is claimed");
        let on = on.expect("the beacon is bound on a rung");
        assert_eq!(
            known,
            vec![on],
            "the endpoint knows rungs that the beacon did not bind"
        );
        assert_eq!(
            booked,
            vec![on],
            "the book names rungs that the beacon did not bind"
        );
    });
}

/// What a joiner met on a ladder of two rungs, see [`dial_of_the_rendezvous_after_the_bind`].
struct DialOfTheRendezvous {
    /// How the dial that started before the beacon bound ended, if the test started one.
    early: Option<Result<(), String>>,
    /// How the dial that started after the joiner read the ladder ended.
    result: Result<(), String>,
    /// The rungs that the book of the joiner named for the id before it read the ladder.
    booked_before_the_read: Vec<u16>,
    /// The rungs that the book of the joiner named for the id when the dial ended.
    booked: Vec<u16>,
    /// The rung that the beacon of the mesh bound, and the rung that the other mesh holds.
    own: u16,
    shared: u16,
    /// From the bind of the beacon to the moment when the book named its rung.
    found_after: std_Duration,
}

/// A joiner registers the rendezvous at setup, when no rung is busy, and dials the id. The beacon
/// of its mesh binds a rung. With `other_mesh_holds`, another mesh whose ladder shares the first
/// rung holds it, and the beacon binds the second. With `dial_before_bind`, the dial starts before
/// the beacon binds. The joiner reads the ladder as the event loop does while it is not meshed:
/// the bind check, a probe for each busy rung, and the rung that answers as ours is admitted.
async fn dial_of_the_rendezvous_after_the_bind(
    other_mesh_holds: bool,
    dial_before_bind: bool,
) -> DialOfTheRendezvous {
    let (squat, ports) = ladder_of_two();
    drop(squat);
    let mut params = public_params();
    params.bind_ports = ports.clone();

    let dialer = loopback_endpoint().await;
    let book = lookup::address_book(&dialer);
    // Setup read no busy rung: nothing is offered.
    let offered = setup::rungs_offered_at_setup(&[]);
    setup::register_rendezvous(&book, &params, &offered);

    let other_secret = SecretKey::generate();
    let mut other = public_params();
    other.id = other_secret.public();
    other.secret = other_secret;
    other.bind_ports = vec![ports[0]];
    let other_peer = loopback_endpoint().await;
    let other_book = lookup::address_book(&other_peer);
    let mut other_beacon = None;
    let mut other_probe = None;
    if other_mesh_holds {
        assert!(
            claim::ensure(
                &other,
                &other_peer,
                &other_book,
                &mut other_beacon,
                None,
                &mut other_probe,
            )
            .await,
            "the other mesh claims the first rung: {}",
            testing::port_states(&other.bind_ports)
        );
    }

    let dial = |from: Endpoint, id| {
        tokio_task::spawn(async move {
            from.connect(id, iroh_gossip::ALPN)
                .await
                .map(|_connection| ())
                .map_err(|error| format!("{error:#}"))
        })
    };
    let early_dial = dial_before_bind.then(|| dial(dialer.clone(), params.id));

    let member = loopback_endpoint().await;
    let member_book = lookup::address_book(&member);
    let mut beacon = None;
    let mut probe = None;
    let claimed = claim::ensure(
        &params,
        &member,
        &member_book,
        &mut beacon,
        None,
        &mut probe,
    )
    .await;
    let bound = Instant::now();
    let own_index: usize = beacon
        .as_ref()
        .and_then(|held| held.rung_in(&ports))
        .expect("the beacon is bound on a rung of the ladder");
    let own: u16 = ports[own_index];

    let (reports, mut arrivals) = mpsc::unbounded_channel();
    let mut watch = super::RungWatch::new(reports);
    let booked_before_the_read = booked_rungs(&book, params.id);
    for _ in 0..6 {
        super::read_ladder(&params, &dialer, &book, &mut watch).await;
        if booked_rungs(&book, params.id) == vec![own] {
            break;
        }
        if let Ok(Some(report)) =
            n0future_time::timeout(std_Duration::from_secs(5), arrivals.recv()).await
        {
            watch.note(report, Instant::now());
        }
    }
    let found_after = bound.elapsed();

    let early = match early_dial {
        Some(early) => Some(
            tokio_time::timeout(std_Duration::from_secs(10), early)
                .await
                .expect("the dial ends in 10 s")
                .expect("the dial task ends"),
        ),
        None => None,
    };
    let result = tokio_time::timeout(std_Duration::from_secs(10), dial(dialer.clone(), params.id))
        .await
        .expect("the dial ends in 10 s")
        .expect("the dial task ends");
    let booked = booked_rungs(&book, params.id);

    watch.finish().await;
    if let Some(held) = beacon.take() {
        held.shed_and_wait().await;
    }
    if let Some(held) = other_beacon.take() {
        held.shed_and_wait().await;
    }
    member.close().await;
    other_peer.close().await;
    dialer.close().await;
    assert!(claimed, "the mesh binds a rung of its ladder");
    DialOfTheRendezvous {
        early,
        result,
        booked_before_the_read,
        booked,
        own,
        shared: ports[0],
        found_after,
    }
}

/// The control: no other mesh holds a rung. The joiner offers no rung at setup, so it learns the
/// rung of the beacon by its read of the ladder, within a probe, which is well under a heal tick.
#[test]
fn a_joiner_finds_a_beacon_that_binds_after_its_setup_within_one_probe() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let met = dial_of_the_rendezvous_after_the_bind(false, false).await;
        assert_eq!(met.result, Ok(()), "the dial of the rendezvous");
        assert_eq!(
            met.booked,
            vec![met.own],
            "the book names the rung of the beacon"
        );
        assert!(
            met.found_after < std_Duration::from_secs(2),
            "the book named the rung of the beacon after {:?}",
            met.found_after
        );
    });
}

/// Another mesh holds a rung of the ladder of the joiner, a rung that was free at setup. The dial
/// of the rendezvous connects at the first try, and the rung of the other mesh never enters the
/// book. A book that offers the whole ladder ends the dial on the answer of the other mesh with
/// `UnknownIssuer`: the 24-mesh load test, which runs 24 ladders of 8 ports in one host, shows it.
#[test]
fn a_dial_of_the_rendezvous_does_not_meet_another_mesh_that_holds_a_rung_free_at_setup() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let met = dial_of_the_rendezvous_after_the_bind(true, false).await;
        assert_eq!(
            met.result,
            Ok(()),
            "the dial of the rendezvous ended on the answer of the other mesh"
        );
        assert_ne!(met.shared, met.own, "the beacon binds the second rung");
        assert!(
            met.booked_before_the_read.is_empty(),
            "the book offered a rung that nobody read as ours, among them the rung of the other \
             mesh ({})",
            met.shared
        );
        assert_eq!(
            met.booked,
            vec![met.own],
            "the book names the rung of the other mesh ({})",
            met.shared
        );
    });
}

/// The same, with a dial that starts before the beacon binds. The book offers nothing then, so that dial waits for an
/// address. The read of the ladder writes the rung of the beacon, and the same dial reaches the beacon.
#[test]
fn a_dial_that_starts_before_the_beacon_binds_reaches_it_and_not_another_identity() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let met = dial_of_the_rendezvous_after_the_bind(true, true).await;
        assert_eq!(
            met.early,
            Some(Ok(())),
            "the dial that waited for the address"
        );
        assert_eq!(met.result, Ok(()), "the dial after the read of the ladder");
        assert_eq!(
            met.booked,
            vec![met.own],
            "the book names the rung of the beacon, and no other"
        );
    });
}

/// The verdict of one rival probe of a ladder of two rungs. Another mesh whose ladder shares a rung
/// holds one, and the beacon of this mesh holds the other. With `foreign_lower`, the other mesh holds
/// the lower port.
async fn rival_verdict_past_another_meshs_rung(foreign_lower: bool) -> Option<bool> {
    let (squat, mut ports) = ladder_of_two();
    drop(squat);
    ports.sort_unstable();
    if !foreign_lower {
        ports.reverse();
    }
    let mut params = public_params();
    params.bind_ports = ports.clone();

    let other_secret = SecretKey::generate();
    let mut other = public_params();
    other.id = other_secret.public();
    other.secret = other_secret;
    other.bind_ports = vec![ports[0]];
    let other_peer = loopback_endpoint().await;
    let other_book = lookup::address_book(&other_peer);
    let mut other_beacon = None;
    let mut other_probe = None;
    assert!(
        claim::ensure(
            &other,
            &other_peer,
            &other_book,
            &mut other_beacon,
            None,
            &mut other_probe,
        )
        .await,
        "the other mesh claims its rung"
    );
    let member = loopback_endpoint().await;
    let member_book = lookup::address_book(&member);
    let mut beacon = None;
    let mut probe = None;
    let claimed = claim::ensure(
        &params,
        &member,
        &member_book,
        &mut beacon,
        None,
        &mut probe,
    )
    .await;
    assert!(
        claimed,
        "the mesh binds the free rung past the rung of the other mesh"
    );

    let node = SecretKey::generate().public();
    let mut rival = spawn_rival_probe(&params, node, ask_before_claim()).await;
    let verdict = n0future_time::timeout(
        std_Duration::from_secs(20),
        rival_probe::probe_verdict(&mut rival),
    )
    .await;

    if let Some(held) = beacon.take() {
        held.shed_and_wait().await;
    }
    if let Some(held) = other_beacon.take() {
        held.shed_and_wait().await;
    }
    member.close().await;
    other_peer.close().await;
    verdict.ok()
}

/// The rival probe of a private ladder asks whether anybody serves the rendezvous id on any rung.
/// A probe that dials the whole ladder through one endpoint takes the answer of another mesh that
/// holds a shared rung for the answer of the id: the identity does not match, the probe reads
/// foreign, and the verdict says "free" while the beacon of this mesh is live on another rung. Which
/// answer comes first is the luck of the ports, so the test asks 8 fresh ladders, in both orders of
/// ports. Each rung has its own probe, and any rung that answers as ours is a rival.
#[test]
fn the_rival_probe_of_a_ladder_finds_the_beacon_past_the_rung_of_another_mesh() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let mut verdicts = Vec::new();
        for round in 0..8 {
            verdicts.push(rival_verdict_past_another_meshs_rung(round % 2 == 0).await);
        }
        assert!(
            verdicts.iter().all(|verdict| *verdict == Some(true)),
            "the probe read the rendezvous as free while the beacon of the mesh is live: {verdicts:?}"
        );
    });
}

/// A rung that says nothing is not offered. A foreign beacon on a loaded host can read as silent
/// before it reads as foreign, and a rung in the book that nobody proved to be ours ends a dial on the
/// identity of another mesh, and no later registration takes it out. The read asks the rung again,
/// and a beacon of this mesh on a loaded host answers a later probe as ours.
#[test]
fn a_silent_rung_stays_out_of_the_book_and_is_asked_again() {
    use super::{RungReport, RungWatch};
    use crate::lookup::ProbeAnswer;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let silent =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback socket");
        let rung = silent.local_addr().expect("its address").port();
        let mut params = public_params();
        params.bind_ports = vec![rung];
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let (reports, _arrivals) = mpsc::unbounded_channel();
        let mut watch = RungWatch::new(reports);
        watch.note(
            RungReport {
                port: rung,
                answer: ProbeAnswer::NoAnswer,
                generation: 1,
            },
            Instant::now(),
        );

        super::read_ladder(&params, &peer, &book, &mut watch).await;

        let booked: Vec<u16> = booked_rungs(&book, params.id);
        let asked_again = watch.in_flight.contains_key(&rung);
        watch.finish().await;
        peer.close().await;
        assert!(booked.is_empty(), "the book names a rung that said nothing");
        assert!(asked_again, "a rung that said nothing is asked again");
    });
}

/// A member that knows a holder does not walk the ladder, and its book names the rung of the
/// holder that it read last. When the holder moves to another rung, the member reads the
/// ladder again without claiming, and the book names the new rung.
#[test]
fn a_member_that_knows_a_holder_finds_the_rung_it_moved_to() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let rungs: Vec<u16> = (0..2).map(|_| testing::free_udp_port()).collect();
        let mut params = public_params();
        params.bind_ports = rungs.clone();
        let holder_peer = loopback_endpoint().await;
        let holder_book = lookup::address_book(&holder_peer);
        let mut beacon = None;
        assert!(
            claim::claim(&params, &holder_peer, &holder_book, &mut beacon).await,
            "a member that knows a holder finds the rung it moved to: {}",
            testing::port_states(&params.bind_ports)
        );
        let held_rung = beacon.as_ref().and_then(|held| held.rung_in(&rungs));
        let on = held_rung.expect("the beacon is bound on a rung");
        let stale = rungs[1 - on];

        let member = loopback_endpoint().await;
        let book = lookup::address_book(&member);
        lookup::replace_peer_addr(&book, rung_ladder::rendezvous_holder_addr(&params, stale));
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        let mut rungs_watch = super::RungWatch::new(reports);
        for _ in 0..3 {
            super::refresh_holder_rung(&params, &member, &book, &mut rungs_watch).await;
            let held = book
                .info_of(params.id)
                .map(EndpointInfo::into_endpoint_addr);
            let held_ref = held.as_ref();
            let single = held_ref.is_some_and(|address| address.ip_addrs().count() == 1);
            let on_rung = |socket: &net::SocketAddr| socket.port() == rungs[on];
            let ours: bool = single
                && held
                    .as_ref()
                    .is_some_and(|address| address.ip_addrs().all(on_rung));
            if ours {
                break;
            }
            if let Ok(Some(report)) =
                n0future_time::timeout(std_Duration::from_secs(5), arrivals.recv()).await
            {
                rungs_watch.note(report, Instant::now());
            }
        }
        rungs_watch.finish().await;

        let entry = book
            .info_of(params.id)
            .expect("an entry")
            .into_endpoint_addr();
        let kept: Vec<u16> = entry.ip_addrs().map(net::SocketAddr::port).collect();
        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        member.close().await;
        holder_peer.close().await;
        assert_eq!(kept, vec![rungs[on]], "the book still names the old rung");
    });
}

/// The rung that a member read as ours is offered for one heal tick after the reading. A member
/// that is meshed does not read the ladder again, so if the beacon is gone and a foreign beacon
/// of another mesh binds the port, the book must not offer it at each heal registration until
/// a probe reads it foreign.
#[test]
fn a_rung_read_as_ours_is_not_offered_after_a_heal_tick_without_a_new_reading() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let rung = 40_001;
        let mut rungs = super::RungWatch::detached();
        rungs.clear_foreign(rung);
        assert_eq!(
            rungs.offered_rungs(),
            vec![rung],
            "a fresh reading is offered"
        );

        rungs.expire_ours();

        let none: Vec<u16> = Vec::new();
        assert_eq!(
            rungs.offered_rungs(),
            none,
            "a stale reading as ours is still offered after its owner left"
        );
        rungs.clear_foreign(rung);
        assert_eq!(
            rungs.offered_rungs(),
            vec![rung],
            "a new reading offers it again"
        );
    });
}

/// The beacon that this member holds is checked on its own rung: a check that reads ours keeps
/// the rung offered, or the holder would drop it from its book one heal tick after the bind.
#[test]
fn the_check_of_our_own_rung_keeps_it_offered() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::RungReport;
        use crate::lookup::ProbeAnswer;

        let params = public_params();
        let node = SecretKey::generate().public();
        let rung = 40_002;
        let mut rungs = super::RungWatch::detached();
        rungs.clear_foreign(rung);
        rungs.note(
            RungReport {
                port: rung,
                answer: ProbeAnswer::Ours,
                generation: 0,
            },
            Instant::now(),
        );
        rungs.expire_ours();

        let failed = rungs.own_rung_failed(&params, node, rung);

        assert!(!failed, "a rung that answers as ours has not failed");
        assert_eq!(
            rungs.offered_rungs(),
            vec![rung],
            "the check of the own rung did not keep it offered"
        );
    });
}

/// A ladder of 2 loopback rungs, a peer endpoint that settled on the first one (the book and the
/// endpoint both name it), and the watch that read it as ours.
async fn member_settled_on_the_first_rung() -> (
    RendezvousParams,
    Vec<u16>,
    Endpoint,
    AddressBook,
    super::RungWatch,
) {
    let (squat, ports) = ladder_of_two();
    drop(squat);
    let mut params = public_params();
    params.bind_ports = ports.clone();
    let peer = loopback_endpoint().await;
    let book = lookup::address_book(&peer);
    let mut rungs = super::RungWatch::detached();
    rungs.clear_foreign(ports[0]);
    rung_ladder::settle_on_rung(&params, &peer, &book, ports[0]).await;
    assert_eq!(
        rungs_known_to(&peer, params.id).await,
        vec![ports[0]],
        "the endpoint settled on the rung"
    );
    (params, ports, peer, book, rungs)
}

/// The registration at a hard re-bootstrap edge forgets a rung only on evidence that it is not
/// ours. After a stall the stamp of the rung that the holder bound is old, and nothing has read
/// the rung since, so the absence of a reading says nothing: the holder keeps its rung in the book
/// and on the endpoint. `run_heal` runs before the co-host arm, and nothing registers the rung
/// again while the beacon lives.
#[test]
fn a_hard_edge_keeps_the_rung_that_the_holder_bound() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (params, ports, peer, book, mut rungs) = member_settled_on_the_first_rung().await;
        let node = SecretKey::generate().public();
        rungs.expire_ours();

        setup::reregister_rendezvous(&book, &peer, &params, &rungs).await;
        let failed = rungs.own_rung_failed(&params, node, ports[0]);

        let known = rungs_known_to(&peer, params.id).await;
        let booked = booked_rungs(&book, params.id);
        rungs.finish().await;
        peer.close().await;
        assert!(!failed, "a check that is out has not failed");
        assert_eq!(
            known,
            vec![ports[0]],
            "the endpoint lost the rung of the holder"
        );
        assert_eq!(
            booked,
            vec![ports[0]],
            "the book lost the rung of the holder"
        );
    });
}

/// A member that is not the holder keeps the hint too: the rung that it read as ours long ago
/// stays in the book and on the endpoint, so the dial of `tick_heal_hard` has an address. A rung
/// that nobody read since is no evidence against it.
#[test]
fn a_hard_edge_keeps_the_hint_of_a_member_that_is_not_the_holder() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (params, ports, peer, book, mut rungs) = member_settled_on_the_first_rung().await;
        rungs.expire_ours();

        setup::reregister_rendezvous(&book, &peer, &params, &rungs).await;

        let known = rungs_known_to(&peer, params.id).await;
        let booked = booked_rungs(&book, params.id);
        peer.close().await;
        assert_eq!(known, vec![ports[0]], "the endpoint lost the hint");
        assert_eq!(booked, vec![ports[0]], "the book lost the hint");
    });
}

/// Evidence that a rung is not ours is a reading of foreign (another mesh holds the port, the
/// case of UnknownIssuer): the registration takes the rung out of the book and off the endpoint.
#[test]
fn a_hard_edge_takes_a_rung_that_was_read_as_foreign_out_of_the_book_and_the_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (params, ports, peer, book, mut rungs) = member_settled_on_the_first_rung().await;
        rungs.mark_foreign(ports[0]);

        setup::reregister_rendezvous(&book, &peer, &params, &rungs).await;

        let known = rungs_known_to(&peer, params.id).await;
        let booked = booked_rungs(&book, params.id);
        peer.close().await;
        let none: Vec<u16> = Vec::new();
        assert_eq!(known, none, "the endpoint still knows a foreign rung");
        assert_eq!(booked, none, "the book still names a foreign rung");
    });
}

/// A member that knows a holder reads the ladder again when it lost the link, and a rung that
/// reads as foreign leaves the book and the endpoint at once: it is no longer the rung of the
/// holder, and a dial of the id would end on the identity of another mesh.
#[test]
fn a_rung_that_reads_as_foreign_while_a_holder_is_followed_leaves_the_book_and_the_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::RungReport;
        use crate::lookup::ProbeAnswer;

        let (params, ports, peer, book, mut rungs) = member_settled_on_the_first_rung().await;
        rungs.note(
            RungReport {
                port: ports[0],
                answer: ProbeAnswer::Foreign,
                generation: 0,
            },
            Instant::now(),
        );

        super::refresh_holder_rung(&params, &peer, &book, &mut rungs).await;

        let known = rungs_known_to(&peer, params.id).await;
        let booked = booked_rungs(&book, params.id);
        rungs.finish().await;
        peer.close().await;
        let none: Vec<u16> = Vec::new();
        assert_eq!(known, none, "the endpoint still knows the foreign rung");
        assert_eq!(booked, none, "the book still names the foreign rung");
    });
}

/// A rung is a loopback address and a port. An address of another host that has the same port is
/// not that rung, and forgetting the rung leaves it in the entry.
#[test]
fn forgetting_a_rung_leaves_the_address_of_another_host_with_the_same_port() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (squat, ports) = ladder_of_two();
        drop(squat);
        let mut params = public_params();
        params.bind_ports = ports.clone();
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let elsewhere = net::SocketAddr::from(([192, 0, 2, 7], ports[0]));
        lookup::add_peer_addr(
            &book,
            rung_ladder::rendezvous_holder_addr(&params, ports[0]).with_ip_addr(elsewhere),
        );

        rung_ladder::forget_rungs(&params, &peer, &book, |rung| rung == ports[0]).await;

        let info: Option<EndpointInfo> = book.info_of(params.id);
        let mut kept: Vec<net::SocketAddr> = Vec::new();
        if let Some(info) = info {
            kept = info.ip_addrs().copied().collect();
        }
        peer.close().await;
        assert_eq!(
            kept,
            vec![elsewhere],
            "the entry keeps the address of the other host, and only that one"
        );
    });
}

/// The rungs that `endpoint` knows for `id`.
async fn rungs_known_to(endpoint: &Endpoint, id: EndpointId) -> Vec<u16> {
    let Some(info) = endpoint.remote_info(id).await else {
        return Vec::new();
    };
    let mut known: Vec<u16> = Vec::new();
    for entry in info.addrs() {
        if let iroh::TransportAddr::Ip(socket) = entry.addr() {
            known.push(socket.port());
        }
    }
    known
}

/// The check of the rung of the holder asks for a reading, and the answer comes after the tick.
/// While no check has failed, the rung that the holder bound stays offered. After a check read
/// as not ours (1 miss), a check that is out is no news, so the stamp stays old and the rung
/// leaves the offered set when a heal tick has passed.
#[test]
fn a_holder_that_missed_a_check_does_not_stamp_its_rung_while_the_next_check_is_out() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::RungReport;
        use crate::lookup::ProbeAnswer;

        let params = public_params();
        let node = SecretKey::generate().public();
        let rung = 40_004;
        let mut rungs = super::RungWatch::detached();
        rungs.clear_foreign(rung);
        rungs.note(
            RungReport {
                port: rung,
                answer: ProbeAnswer::Foreign,
                generation: 0,
            },
            Instant::now(),
        );
        let first = rungs.own_rung_failed(&params, node, rung);
        rungs.expire_readings();
        rungs.expire_ours();

        let second = rungs.own_rung_failed(&params, node, rung);

        let offered = rungs.offered_rungs();
        rungs.finish().await;
        assert!(!first, "1 miss is not a failure");
        assert!(!second, "a check that is out has not failed");
        let nothing: Vec<u16> = Vec::new();
        assert_eq!(
            offered, nothing,
            "a holder that missed a check stamped its rung while the next check was out"
        );
    });
}

/// A rung that this member released is not read as ours from the cache. `release_rung` takes it out
/// of `ours`, but the reading of the walk stays readable for a heal tick, and a later walk that
/// reaches the port while it is still busy would take that reading for the answer of the rung
/// and offer a rung that was just shed. Only a later reading can say what holds it.
#[test]
fn a_rung_that_was_released_is_not_read_as_ours_from_its_cache() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{RungRead, RungReport};
        use crate::lookup::ProbeAnswer;

        let rung = 40_005;
        let mut rungs = super::RungWatch::detached();
        rungs.clear_foreign(rung);
        rungs.note(
            RungReport {
                port: rung,
                answer: ProbeAnswer::Ours,
                generation: 0,
            },
            Instant::now(),
        );
        assert_eq!(
            rungs.reading(rung, Instant::now()),
            RungRead::Ours,
            "a fresh reading is read as ours"
        );

        rungs.release_rung(rung);

        assert_eq!(
            rungs.reading(rung, Instant::now()),
            RungRead::Unknown,
            "the cached reading of a rung that was released still says ours"
        );
    });
}

/// The holder of the beacon asks for a reading of its own rung every heal tick, and the answer
/// comes after the tick that asked. While the check is out, the rung is still the one that the
/// holder bound, so it stays offered: without a reading to stamp it, the rung left the offered
/// set every second tick and came back with the next answer.
#[test]
fn a_holder_keeps_its_rung_offered_while_the_check_of_that_rung_is_out() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let params = public_params();
        let node = SecretKey::generate().public();
        let rung = 40_003;
        let mut rungs = super::RungWatch::detached();
        rungs.clear_foreign(rung);
        rungs.expire_ours();

        let failed = rungs.own_rung_failed(&params, node, rung);

        let offered = rungs.offered_rungs();
        rungs.finish().await;
        assert!(!failed, "a check that is out has not failed");
        assert_eq!(
            offered,
            vec![rung],
            "the rung of the held beacon left the offered set while its check was out"
        );
    });
}

/// A rung that a foreign listener held and that this member then binds is its own rung: it
/// is not foreign any more, or `register_rendezvous` would leave it out of the book after each
/// heal.
/// The flag is up when the claim returns, so no loop turn stands between a bind and a handshake
/// with it.
#[test]
fn a_claim_marks_that_this_run_began_to_bind_a_beacon() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let mut params = public_params();
        params.bind_ports = vec![0];
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let before = params.beacon_begun.is_set();

        let claimed = claim::claim(&params, &peer, &book, &mut beacon).await;
        let after = params.beacon_begun.is_set();

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        assert!(claimed, "the free rung is claimed");
        assert!(!before, "no bind has started yet");
        assert!(after, "the claim began a bind");
    });
}

#[test]
fn a_rung_that_this_member_binds_is_no_longer_foreign() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        // Port 0: the claim binds a port that the OS picks, so no other test can take it between
        // a free-port check and the bind.
        let rung = 0;
        let mut params = public_params();
        params.bind_ports = vec![rung];
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut rungs = super::RungWatch::detached();
        rungs.mark_foreign(rung);

        let outcome = claim::claim_holder(&params, &peer, &book, &mut beacon, &mut rungs).await;

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        assert_eq!(outcome, super::Held::Claimed, "the free rung is claimed");
        assert_eq!(
            rungs.offered_rungs(),
            vec![rung],
            "the rung of our own beacon is still read as foreign, or is not offered"
        );
    });
}

/// The entry after a claim holds the relay rung of the rendezvous and the direct addresses of
/// the new holder, and none of a former holder's. A lane peer, whose IP transports are cleared,
/// dials the bare id and can use only the relay rung.
#[test]
fn a_claim_keeps_the_relay_rung_of_the_rendezvous() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut params = public_params();
    params.bootstrap_relay = Some("https://relay.example/".parse().expect("relay url"));
    let at = |port: u16| {
        iroh::EndpointAddr::new(params.id)
            .with_ip_addr(net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)))
    };
    let book = AddressBook::default();
    lookup::add_peer_addr(&book, at(4000));

    lookup::replace_peer_addr(&book, rung_ladder::holder_entry(at(5000), &params, &[]));

    let entry = book
        .info_of(params.id)
        .expect("an entry")
        .into_endpoint_addr();
    assert!(
        entry
            .addrs
            .iter()
            .any(|address| matches!(address, iroh::TransportAddr::Relay(_))),
        "the relay rung that the mesh registered is gone"
    );
    let ports: Vec<u16> = entry.ip_addrs().map(net::SocketAddr::port).collect();
    assert_eq!(ports, vec![5000], "the address of a former holder stays");
}

#[test]
fn a_public_rendezvous_is_named_at_its_relay_rung() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut params = public_params();
    params.bootstrap_relay = Some("https://relay.example/".parse().expect("relay url"));

    let address = rendezvous_addr(&params).expect("a public rendezvous has a rung to name");

    assert_eq!(
        address.id, params.id,
        "a public rendezvous is named at its relay rung"
    );
    assert!(
        address
            .addrs
            .iter()
            .any(|address| matches!(address, iroh::TransportAddr::Relay(_))),
        "the probe must dial the rung the beacon homes on, not a bare id"
    );
}

/// The rungs of a ladder, as URLs that nothing serves.
fn unserved_rungs(names: &[&str]) -> Vec<iroh::RelayUrl> {
    names
        .iter()
        .map(|name| {
            format!("https://{name}.example/")
                .parse()
                .expect("a rung URL")
        })
        .collect()
}

/// **The rendezvous is named at every rung of the list of the member, not at the one rung that
/// its own walk chose.**
///
/// The walk gives each rung 10 s. A member on a loaded host loses that race on rung 0 and moves to
/// rung 1, and its peer on a quiet host stays on rung 0. Each then dials the rung of its own walk,
/// the beacon of the other is somewhere else, and the two never meet. The rung that a beacon homes
/// on is always a rung of the list, so an address that names them all reaches it.
#[test]
fn the_rendezvous_address_names_every_rung_of_the_choice_of_the_member() {
    use std::collections::BTreeSet;

    let _guard = ::habilis_network_test_tracing::init();
    let list = unserved_rungs(&["a", "b", "c"]);
    let mut params = public_params();
    params.lookups = LookupOpts::new(testing::custom_relays(&list));
    params.bootstrap_relay = list.get(2).cloned();

    let address = rendezvous_addr(&params).expect("a list is nameable");

    let named: BTreeSet<iroh::RelayUrl> = address.relay_urls().cloned().collect();
    let wanted: BTreeSet<iroh::RelayUrl> = list.into_iter().collect();
    assert_eq!(
        named, wanted,
        "the address names the rung of the walk and no other"
    );
}

/// The default choice names the whole default list, and a member with no relay names none.
#[test]
fn the_rendezvous_address_follows_the_relay_choice() {
    use crate::protocol::meshes::RelayChoice;
    use std::collections::BTreeSet;

    let _guard = ::habilis_network_test_tracing::init();
    let mut pinned = public_params();
    pinned.lookups = LookupOpts::new(RelayChoice::Pinned);
    pinned.bootstrap_relay = lookup::relay_list(&RelayChoice::Pinned).last();
    let named: BTreeSet<iroh::RelayUrl> = rendezvous_addr(&pinned)
        .expect("the default list is nameable")
        .relay_urls()
        .cloned()
        .collect();
    let wanted: BTreeSet<iroh::RelayUrl> = lookup::relay_list(&RelayChoice::Pinned).collect();
    assert_eq!(
        named, wanted,
        "the default choice names the whole default list"
    );

    let mut disabled = public_params();
    disabled.lookups = LookupOpts::new(RelayChoice::Disabled);
    assert!(
        rendezvous_addr(&disabled).is_none(),
        "a member with no relay has no relay to name"
    );
}

/// **A joiner whose rung is not the home of the beacon still dials the beacon.**
///
/// The beacon homes on relay B and the joiner on relay A. The joiner dials the address that the
/// rendezvous registration builds. It names every rung of the member, so the dial reaches B. The
/// list holds 2 more relays: one that answers and one that takes the connection and says
/// nothing. The dial must not wait for the rung that is silent, and it opens at most one relay
/// connection to each of the other rungs.
#[test]
fn a_joiner_whose_rung_is_not_the_home_of_the_beacon_still_dials_the_beacon() {
    use crate::lookup::test_relay;
    use iroh::endpoint::{Builder, presets};
    use iroh::{RelayMode, RelayUrl};
    use iroh_relay::server::Server;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        const ALPN: &[u8] = b"habilis-network/test-rung-dial";
        let (relay_a, server_a) = test_relay::spawn_plain().await.expect("relay A");
        let (relay_b, server_b) = test_relay::spawn_plain().await.expect("relay B");
        let (relay_c, server_c) = test_relay::spawn_plain().await.expect("relay C");
        // Takes the connection and never answers: the kernel completes the handshake, nothing
        // reads the request.
        let silent = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent rung");
        let silent_rung: RelayUrl =
            format!("http://{}/", silent.local_addr().expect("its address"))
                .parse()
                .expect("the URL of the silent rung");

        let beacon_builder: Builder = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::custom([relay_b.clone()]))
            .alpns(vec![ALPN.to_vec()]);
        let beacon = beacon_builder.bind().await.expect("bind the beacon");
        let joiner_builder: Builder =
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([relay_a.clone()]));
        let joiner = joiner_builder.bind().await.expect("bind the joiner");
        beacon.online().await;
        joiner.online().await;
        let accepting = beacon.clone();
        let accept = n0future_task::spawn(async move {
            if let Some(incoming) = accepting.accept().await
                && let Ok(connection) = incoming.await
            {
                connection.closed().await;
            }
        });

        let mut params = public_params();
        params.id = beacon.id();
        let list = vec![
            silent_rung,
            relay_a.clone(),
            relay_b.clone(),
            relay_c.clone(),
        ];
        params.lookups = LookupOpts::new(testing::custom_relays(&list));
        params.bootstrap_relay = Some(relay_a);
        let address = rendezvous_addr(&params).expect("an address");
        let accepts = |server: &Server| server.metrics().server.accepts.get();
        let before = [&server_a, &server_b, &server_c].map(accepts);

        let started = Instant::now();
        let dialed =
            n0future_time::timeout(std_Duration::from_secs(10), joiner.connect(address, ALPN))
                .await;
        let took = started.elapsed();
        let after = [&server_a, &server_b, &server_c].map(accepts);

        joiner.close().await;
        beacon.close().await;
        accept.abort();
        drop(silent);
        assert!(
            matches!(dialed, Ok(Ok(_))),
            "the dial to a beacon on another rung failed: {dialed:?}"
        );
        assert!(
            took < std_Duration::from_secs(5),
            "the dial waited for the silent rung: {took:?}"
        );
        eprintln!(
            "relay connections opened by the dial (A, B, C): {before:?} -> {after:?}, {took:?}"
        );
        let opened: [u64; 3] =
            [0, 1, 2].map(|rung: usize| after[rung].saturating_sub(before[rung]));
        assert!(
            opened.iter().all(|count| *count <= 1),
            "the dial opened more than one connection to a rung: {opened:?}"
        );
    });
}

/// **The endpoints of a beacon reach a member whose home is another rung.** Each of them homes on 1
/// rung of the list, and the address of a member names the rung of the member.
#[test]
fn the_endpoints_of_a_beacon_reach_a_member_on_another_rung() {
    use super::rendezvous_bind;
    use crate::lookup::{TransportHandles, build_endpoint, test_relay};
    use iroh::EndpointAddr;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        const ALPN: &[u8] = b"habilis-network/test-other-rung";
        let (relay_a, _server_a) = test_relay::spawn_plain().await.expect("relay A");
        let (relay_b, _server_b) = test_relay::spawn_plain().await.expect("relay B");
        let options = TransportOpts {
            udp: false,
            ..TransportOpts::default()
        };
        let handles = TransportHandles {
            options,
            ..TransportHandles::default()
        };
        let home_on_b = LookupOpts::new(RelayChoice::Custom(vec![relay_b.clone().into()]));
        let member = build_endpoint(&home_on_b, None, None, vec![ALPN.to_vec()], handles)
            .await
            .expect("bind the member");
        member.online().await;
        let accepting = member.clone();
        let accept = n0future_task::spawn(async move {
            while let Some(incoming) = accepting.accept().await {
                if let Ok(connection) = incoming.await {
                    connection.closed().await;
                }
            }
        });
        let mut params = public_params();
        let list = vec![relay_a.clone(), relay_b.clone()];
        params.lookups = LookupOpts::new(RelayChoice::Custom(
            list.into_iter().map(Into::into).collect(),
        ));
        params.bootstrap_relay = Some(relay_a);
        params.bind_options = options;

        let node = SecretKey::generate().public();
        let beacon = rendezvous_bind::build_public_rendezvous_endpoint(&params, node).await;
        let (beacon, _lane) = beacon.expect("bind the beacon");
        let of_holder = super::build_prober(&params, ProbePurpose::OfHolder).await;
        let before_claim = super::build_prober(&params, ProbePurpose::BeforeClaim).await;
        let address = EndpointAddr::new(member.id()).with_relay_url(relay_b);
        for (name, endpoint) in [
            ("the beacon", beacon),
            ("the prober of a holder", of_holder.expect("bind")),
            ("the prober before a claim", before_claim.expect("bind")),
        ] {
            let dial = endpoint.connect(address.clone(), ALPN);
            let dialed = n0future_time::timeout(std_Duration::from_secs(10), dial).await;
            endpoint.close().await;
            assert!(
                matches!(dialed, Ok(Ok(_))),
                "{name} does not reach a member on another rung: {dialed:?}"
            );
        }
        member.close().await;
        accept.abort();
    });
}

/// **A rival probe from another rung finds the beacon, so the two beacons yield.**
///
/// The probe dials the same address as the registration. With one rung, a member whose walk read
/// rung A asked "does anyone serve this id?" on A, heard nothing from the beacon on B, read "free",
/// and claimed a second beacon of the same id. With every rung named, the probe reaches B and
/// reads "a rival is there", and the claim waits for the contest that already decides it.
#[test]
fn a_rival_probe_from_another_rung_finds_the_beacon() {
    use crate::lookup::test_relay;
    use crate::protocol::meshes::RelayChoice;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay_a, _server_a) = test_relay::spawn_plain().await.expect("relay A");
        let (relay_b, _server_b) = test_relay::spawn_plain().await.expect("relay B");
        let mut on_b = public_params();
        on_b.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay_b)));
        on_b.bootstrap_relay = Some(relay_b.clone());
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let claimed = claim::claim(&on_b, &peer, &book, &mut beacon).await;
        assert!(claimed, "the beacon on rung B stands up");

        let mut on_a = public_params();
        on_a.id = on_b.id;
        on_a.secret = on_b.secret.clone();
        on_a.lookups = LookupOpts::new(RelayChoice::Custom(vec![
            relay_a.clone().into(),
            relay_b.into(),
        ]));
        on_a.bootstrap_relay = Some(relay_a);
        let node = SecretKey::generate().public();
        let mut probe = spawn_rival_probe(&on_a, node, ask_before_claim()).await;
        let verdict = n0future_time::timeout(
            std_Duration::from_secs(20),
            rival_probe::probe_verdict(&mut probe),
        )
        .await;

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        assert!(
            matches!(verdict, Ok(true)),
            "the probe from rung A did not find the beacon on rung B: {verdict:?}"
        );
    });
}

/// **A claim again binds a new beacon and closes the old one.**
///
/// The new beacon binds with no probe before it, so the claim reads `Claimed`; the old endpoint is
/// closed and the new one is live: the node has 1 endpoint of the id.
#[test]
fn a_claim_again_binds_a_new_beacon_and_closes_the_old_one() {
    use super::{Held, RungWatch};
    use crate::lookup::test_relay;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let mut params = public_params();
        params.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay)));
        params.bootstrap_relay = Some(relay);
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        assert!(
            claim::claim(&params, &peer, &book, &mut beacon).await,
            "the beacon stands up"
        );
        let old: Endpoint = beacon.as_ref().expect("a beacon").endpoint.clone();
        let (reports, _arrivals) = mpsc::unbounded_channel();
        let mut rungs = RungWatch::new(reports);

        let mut closing = None;
        let result =
            claim::claim_again(&params, &peer, &book, &mut beacon, &mut rungs, &mut closing).await;

        let new: Endpoint = beacon.as_ref().expect("a beacon").endpoint.clone();
        settle(&old).await;
        let old_closed = old.is_closed();
        let new_live = !new.is_closed();
        let moved = old.bound_sockets() != new.bound_sockets();
        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        peer.close().await;
        assert_eq!(result, Held::Claimed, "the claim again binds");
        assert!(old_closed, "the old endpoint closed");
        assert!(new_live, "the new endpoint is live");
        assert!(moved, "the new beacon is another endpoint");
    });
}

/// **A claimed beacon names the member that serves it.**
///
/// Two holders of one rendezvous id are the same endpoint id, so a dial that connects does not say
/// which of them answered. The beacon answers the question "who serves you?" with the endpoint id
/// of its own member and the number of the beacon, 40 bytes on a unidirectional stream.
#[test]
fn a_beacon_names_the_member_that_serves_it() {
    use super::BEACON_WHO_ALPN;
    use crate::lookup::test_relay;
    use iroh::RelayMode;
    use iroh::endpoint::presets;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let mut params = public_params();
        params.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay)));
        params.bootstrap_relay = Some(relay.clone());
        let peer = loopback_endpoint().await;
        let member = peer.id();
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let claimed = claim::claim(&params, &peer, &book, &mut beacon).await;
        assert!(claimed, "the beacon stands up");

        let prober = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::custom([relay]))
            .bind()
            .await
            .expect("a prober");
        let address = rendezvous_addr(&params).expect("an address");
        let frame = n0future_time::timeout(std_Duration::from_secs(10), async {
            let connection = prober.connect(address, BEACON_WHO_ALPN).await.ok()?;
            let mut recv = connection.accept_uni().await.ok()?;
            recv.read_to_end(64).await.ok()
        })
        .await;

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        prober.close().await;
        peer.close().await;
        let frame = frame.ok().flatten().expect("the beacon answers");
        assert_eq!(
            frame.first_chunk(),
            Some(member.as_bytes()),
            "the beacon did not name the member that serves it"
        );
        assert_eq!(frame.len(), 40, "the number of the beacon follows the id");
    });
}

/// **An asker with a relay path only gets the answer inside the probe budget.**
///
/// A holder behind a NAT can reach the rendezvous by the relay alone. The beacon-who handler has no
/// path gate of its own (the gate of the rendezvous applies to its gossip accepts), so the frame
/// comes at once: the asker is neither held for the path deadline nor closed as relay-only.
#[test]
fn a_beacon_names_its_member_to_an_asker_with_a_relay_path_only() {
    use super::BEACON_WHO_ALPN;
    use crate::lookup::test_relay;
    use iroh::RelayMode;
    use iroh::endpoint::presets;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let mut params = public_params();
        params.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay)));
        params.bootstrap_relay = Some(relay.clone());
        let peer = loopback_endpoint().await;
        let member = peer.id();
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let claimed = claim::claim(&params, &peer, &book, &mut beacon).await;
        assert!(claimed, "the beacon stands up");

        let prober: Endpoint = Endpoint::builder(presets::Minimal)
            .clear_ip_transports()
            .relay_mode(RelayMode::custom([relay]))
            .bind()
            .await
            .expect("a prober with no IP socket");
        let address = rendezvous_addr(&params).expect("an address");
        let started = Instant::now();
        let frame = n0future_time::timeout(tuning::HEAL_PROBE, async {
            let connection = prober.connect(address, BEACON_WHO_ALPN).await.ok()?;
            let mut recv = connection.accept_uni().await.ok()?;
            recv.read_to_end(64).await.ok()
        })
        .await;
        let took = started.elapsed();

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        prober.close().await;
        peer.close().await;
        let frame = frame.ok().flatten().unwrap_or_default();
        assert!(
            frame.starts_with(member.as_bytes()),
            "an asker with a relay path only did not get the member inside the probe budget: {frame:?}"
        );
        eprintln!("relay-only ask took {took:?}");
    });
}

/// **A beacon that a member binds again is another beacon.** Both ids stay the same, and the answer names the beacon by
/// a number that is drawn at each bind.
#[test]
fn a_member_that_binds_its_beacon_again_serves_another_beacon() {
    use super::beacon_who;
    use crate::lookup::test_relay;
    use crate::protocol::meshes::RelayChoice;
    use iroh::RelayMode;
    use iroh::endpoint::presets;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let budget = std_Duration::from_secs(5);
        let mut params = public_params();
        params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone().into()]));
        params.bootstrap_relay = Some(relay.clone());
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let address = rendezvous_addr(&params).expect("an address");
        let stranger = SecretKey::generate().public();

        let mut answers = Vec::new();
        for _ in 0..2 {
            let mut beacon = None;
            let claimed = claim::claim(&params, &peer, &book, &mut beacon).await;
            assert!(claimed, "the beacon stands up");
            let prober: Endpoint = Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::custom([relay.clone()]))
                .bind()
                .await
                .expect("a prober");
            answers.push(beacon_who::ask_who(&prober, address.clone(), stranger, budget).await);
            prober.close().await;
            if let Some(held) = beacon.take() {
                held.shed_and_wait().await;
            }
        }
        peer.close().await;

        let [
            WhoAnswer::Rival(holder, first),
            WhoAnswer::Rival(holder_again, second),
        ] = answers[..]
        else {
            panic!("the 2 beacons of the member answer: {answers:?}");
        };
        assert_eq!(
            [holder, holder_again],
            [peer.id(); 2],
            "both beacons are of the member"
        );
        assert_ne!(
            first, second,
            "the second beacon has the number of the first"
        );
    });
}

/// A beacon-who handler that writes 5 bytes: a frame that is not an endpoint id.
#[derive(Debug, Clone, Copy)]
struct ShortFrame;

impl ProtocolHandler for ShortFrame {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        if let Ok(mut send) = connection.open_uni().await {
            let _ = send.write_all(b"short").await;
            let _ = send.finish();
            let _ = n0future_time::timeout(std_Duration::from_secs(2), connection.closed()).await;
        }
        Ok(())
    }
}

/// A beacon-who handler that takes the dial and never answers: a slow or wedged beacon.
#[derive(Debug, Clone, Copy)]
struct StalledBeacon;

impl ProtocolHandler for StalledBeacon {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let _ = n0future_time::timeout(std_Duration::from_secs(10), connection.closed()).await;
        Ok(())
    }
}

/// **The ask names who serves a beacon, and reads silence as unknown.**
///
/// `Ours` and `Rival` need the answer of a real beacon. Every other outcome is `Unknown` (nobody
/// reached: a refusal of the ALPN, nobody there) or `Reached` (a connection came up and no valid
/// frame followed: a frame that is not an id, a beacon that stalls). The ask never reads a rival from
/// an absence.
#[test]
fn the_ask_names_who_serves_a_beacon_and_reads_silence_as_unknown() {
    use super::{BEACON_WHO_ALPN, WhoAnswer, beacon_who};
    use crate::lookup::test_relay;
    use iroh::endpoint::{Builder, presets};
    use iroh::protocol::Router;
    use iroh::{EndpointAddr, RelayMode};

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let budget = std_Duration::from_secs(5);
        let mut params = public_params();
        params.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay)));
        params.bootstrap_relay = Some(relay.clone());
        let peer = loopback_endpoint().await;
        let member = peer.id();
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let claimed = claim::claim(&params, &peer, &book, &mut beacon).await;
        assert!(claimed, "the beacon stands up");
        let prober: Endpoint = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::custom([relay.clone()]))
            .bind()
            .await
            .expect("a prober");
        let address = rendezvous_addr(&params).expect("an address");
        let stranger = SecretKey::generate().public();

        let by_stranger = beacon_who::ask_who(&prober, address.clone(), stranger, budget).await;
        let by_member = beacon_who::ask_who(&prober, address, member, budget).await;
        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }

        // Nobody serves this id: the dial finds nothing in the budget.
        let nobody = SecretKey::generate().public();
        let nobody_addr = EndpointAddr::new(nobody).with_relay_url(relay.clone());
        let by_silence =
            beacon_who::ask_who(&prober, nobody_addr, stranger, std_Duration::from_secs(2)).await;

        // An endpoint that does not know the ALPN refuses the dial.
        let unaware_builder: Builder = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::custom([relay.clone()]))
            .alpns(vec![b"habilis-mesh/other/1".to_vec()]);
        let unaware = unaware_builder.bind().await.expect("an endpoint");
        unaware.online().await;
        let unaware_addr = EndpointAddr::new(unaware.id()).with_relay_url(relay.clone());
        let by_refusal = beacon_who::ask_who(&prober, unaware_addr, stranger, budget).await;

        // An endpoint that answers with 5 bytes: not an id.
        let relay_for_stall = relay.clone();
        let short_builder: Builder =
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([relay]));
        let short = short_builder.bind().await.expect("an endpoint");
        short.online().await;
        let router = Router::builder(short.clone())
            .accept(BEACON_WHO_ALPN, ShortFrame)
            .spawn();
        let short_addr = short.addr();
        let by_short_frame = beacon_who::ask_who(&prober, short_addr, stranger, budget).await;

        // An endpoint that takes the dial and never answers.
        let stalled_builder: Builder =
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([relay_for_stall]));
        let stalled = stalled_builder.bind().await.expect("an endpoint");
        stalled.online().await;
        let stalled_router = Router::builder(stalled.clone())
            .accept(BEACON_WHO_ALPN, StalledBeacon)
            .spawn();
        let by_stall = beacon_who::ask_who(
            &prober,
            stalled.addr(),
            stranger,
            std_Duration::from_secs(1),
        )
        .await;

        stalled_router.shutdown().await.expect("the router stops");
        router.shutdown().await.expect("the router stops");
        unaware.close().await;
        prober.close().await;
        peer.close().await;
        assert!(
            matches!(by_stranger, WhoAnswer::Rival(rival, _) if rival == member),
            "a stranger reads the member as a rival: {by_stranger:?}"
        );
        assert_eq!(
            by_member,
            WhoAnswer::Ours,
            "the member reads its own beacon as ours"
        );
        assert!(
            matches!(by_silence, WhoAnswer::Unknown(_)),
            "nobody there: {by_silence:?}"
        );
        assert!(
            matches!(by_refusal, WhoAnswer::Unknown(_)),
            "a refusal of the ALPN: {by_refusal:?}"
        );
        assert!(
            matches!(by_short_frame, WhoAnswer::Reached(_)),
            "a frame that is not an id: {by_short_frame:?}"
        );
        assert!(
            matches!(by_stall, WhoAnswer::Reached(_)),
            "a beacon that stalls: {by_stall:?}"
        );
    });
}

/// **A probe before a claim reads a beacon that stalls as held, not as free.**
///
/// The connection comes up and no frame follows. Someone is there; a claim on the other reading
/// stands up a second holder, and the contest has to undo it.
#[test]
fn a_probe_before_a_claim_reads_a_stalled_beacon_as_held() {
    use super::BEACON_WHO_ALPN;
    use crate::lookup::test_relay;
    use iroh::RelayMode;
    use iroh::endpoint::{Builder, presets};
    use iroh::protocol::Router;

    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let stalled_builder: Builder =
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([relay.clone()]));
        let stalled = stalled_builder.bind().await.expect("an endpoint");
        stalled.online().await;
        let router = Router::builder(stalled.clone())
            .accept(BEACON_WHO_ALPN, StalledBeacon)
            .spawn();
        let mut params = public_params();
        params.id = stalled.id();
        params.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay)));
        params.bootstrap_relay = Some(relay);
        let node = SecretKey::generate().public();

        let mut probe = spawn_rival_probe(&params, node, ask_before_claim()).await;
        let verdict = n0future_time::timeout(
            std_Duration::from_secs(20),
            rival_probe::probe_verdict(&mut probe),
        )
        .await;

        router.shutdown().await.expect("the router stops");
        assert!(
            matches!(verdict, Ok(true)),
            "a beacon that stalls was read as free: {verdict:?}"
        );
    });
}

/// Which asks can find a holder with no relay: before a claim the lookups of the mesh decide, and for a holder the rung
/// of its beacon does.
#[cfg(all(feature = "host", feature = "mdns"))]
#[test]
fn a_lookup_finds_a_holder_with_no_relay_and_a_rung_does_not() {
    use super::ProbePurpose::{BeforeClaim, OfHolder, OfLaterRung};
    use crate::protocol::meshes::RelayChoice;

    let _guard = ::habilis_network_test_tracing::init();
    let rung = unserved_rungs(&["a"]).remove(0);
    let mut params = public_params();
    params.lookups = LookupOpts::new(RelayChoice::Custom(vec![rung.clone().into()]))
        .mdns(false)
        .dht(false);
    let mut finds = |mdns: bool, has_rung: bool, purpose| {
        params.lookups = params.lookups.clone().mdns(mdns);
        params.bootstrap_relay = has_rung.then(|| rung.clone());
        rival_probe::finds_with_no_relay(&params, purpose)
    };

    assert!(!finds(false, true, BeforeClaim), "no lookup but the relay");
    assert!(finds(true, true, BeforeClaim), "mDNS beside the relay");
    assert!(!finds(true, true, OfHolder), "a holder on a rung");
    assert!(!finds(true, true, OfLaterRung), "a later rung");
    assert!(finds(false, false, OfHolder), "a holder with no rung");
}

/// A loopback address is no way to another host, and each other address is one.
#[test]
fn an_endpoint_with_only_loopback_addresses_is_on_no_network() {
    use iroh::EndpointAddr;

    let _guard = ::habilis_network_test_tracing::init();
    let id = SecretKey::from_bytes(&[1u8; 32]).public();
    let at = |sockets: &[&str]| {
        let mut address = EndpointAddr::new(id);
        for socket in sockets {
            address = address.with_ip_addr(socket.parse().expect("a socket address"));
        }
        address
    };
    let cases: [(&[&str], bool); 5] = [
        (&[], false),
        (&["127.0.0.1:1", "[::1]:1"], false),
        (&["127.0.0.1:1", "192.0.2.1:1"], true),
        (&["[2001:db8::1]:1"], true),
        (&["169.254.0.1:1"], true),
    ];
    for (sockets, expected) in cases {
        assert_eq!(
            rival_probe::is_on_a_network(&at(sockets)),
            expected,
            "the addresses {sockets:?}"
        );
    }
}

/// **A member with no reachable rung reads the rendezvous as held, not as free.**
///
/// The walk found no rung, so `bootstrap_relay` is `None` while the ladder is not empty. The beacon
/// and the prober of such a member have no relay (`beacon_lookups` maps no rung to no relay). An
/// address that named the ladder would send a prober with no relay to dial relays, and the dial
/// would run out and read "free". The member would claim a beacon with no relay. With mDNS and DHT
/// off nothing can resolve the id, so the probe must not dial, and reads "held".
#[test]
fn a_member_with_no_reachable_rung_reads_the_rendezvous_as_held() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let mut params = public_params();
        params.lookups = LookupOpts::new(testing::custom_relays(&unserved_rungs(&["a", "b"])))
            .mdns(false)
            .dht(false);
        params.bootstrap_relay = None;
        let node = SecretKey::generate().public();

        let mut probe = spawn_rival_probe(&params, node, ask_before_claim()).await;
        let verdict = n0future_time::timeout(
            std_Duration::from_secs(20),
            rival_probe::probe_verdict(&mut probe),
        )
        .await;

        assert!(
            matches!(verdict, Ok(true)),
            "a member with no reachable rung and no lookup read the rendezvous as free: {verdict:?}"
        );
    });
}

#[test]
fn a_private_rendezvous_is_named_at_every_ladder_rung() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut params = public_params();
    params.bind_ports = vec![4001, 4002, 4003];

    let address = rendezvous_addr(&params).expect("a ladder is always nameable");

    let rungs = address
        .addrs
        .iter()
        .filter(|address| matches!(address, iroh::TransportAddr::Ip(_)))
        .count();
    assert_eq!(
        rungs, 3,
        "iroh's node-id dial reaches whichever rung the beacon bound, so name them all"
    );
}

#[test]
fn nothing_to_name_is_none_not_a_bare_id() {
    // Relay disabled and no ladder: mDNS/DHT are the only resolution
    // channel, and handing back a bare id would look like an address the
    // caller could dial when it is not one.
    let _guard = ::habilis_network_test_tracing::init();
    let params = public_params();
    assert!(
        params.bootstrap_relay.is_none() && params.bind_ports.is_empty(),
        "nothing to name yields no address"
    );

    assert!(
        rendezvous_addr(&params).is_none(),
        "nothing to name yields no rendezvous address"
    );
}

#[test]
fn an_answered_probe_is_taken_at_its_word() {
    let _guard = ::habilis_network_test_tracing::init();
    assert!(
        rival_probe::verdict_of(Ok(WhoAnswer::Reached(Cause::RungAnsweredAsId))),
        "a rival answered"
    );
    assert!(
        !rival_probe::verdict_of(Ok(WhoAnswer::Unknown(Cause::NoRungAnswered))),
        "nobody answered; the id is free"
    );
    // `RecvError` cannot be constructed here, so the unanswered case is
    // covered end-to-end by `a_probe_whose_task_dies_frees_the_slot_too`.
}

#[test]
fn a_verdict_is_delivered_once_and_frees_the_slot() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (tx, rx) = oneshot::channel();
        let (probe, endpoint) = probe_for(rx).await;
        let mut slot = Some(probe);
        tx.send(WhoAnswer::Unknown(Cause::NoRungAnswered))
            .expect("verdict accepted");

        assert!(
            !rival_probe::probe_verdict(&mut slot).await,
            "the rendezvous is free"
        );
        // Cleared, or the loop's arm would re-fire on the closed channel
        // forever and no later tick could ever start a fresh probe.
        assert!(slot.is_none(), "the slot is free for the next probe");
        endpoint.close().await;
    });
}

#[test]
fn an_unanswerable_probe_reads_held_not_free() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        // Relay disabled, no ladder, and no mDNS/DHT on the mesh: the probe
        // has no dialable address (`nothing_to_name_is_none_not_a_bare_id`
        // pins that half) and no lookup that could resolve the bare id. A
        // dial would only ever time out, and a timeout must not read as
        // "free" — claiming blind is the duplicate-beacon collision the
        // probe exists to prevent, and `gossip::recv::arms_reclaim`'s
        // widened gate leans on exactly this.
        let params = public_params();
        let mut slot =
            spawn_rival_probe(&params, SecretKey::generate().public(), ask_before_claim()).await;
        assert!(
            slot.is_some(),
            "the probe reports a verdict, it does not vanish"
        );
        assert!(
            rival_probe::probe_verdict(&mut slot).await,
            "an unanswerable probe reads as held, never as free"
        );
    });
}

#[test]
fn a_probe_whose_task_dies_frees_the_slot_too() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (tx, rx): (oneshot::Sender<WhoAnswer>, oneshot::Receiver<WhoAnswer>) =
            oneshot::channel();
        let (probe, endpoint) = probe_for(rx).await;
        let mut slot = Some(probe);
        drop(tx);

        assert!(
            rival_probe::probe_verdict(&mut slot).await,
            "could not tell; stay a peer"
        );
        assert!(slot.is_none(), "a dead probe must not wedge the slot");
        endpoint.close().await;
    });
}

#[test]
fn no_probe_means_the_arm_never_fires() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let mut slot: Option<RivalProbe> = None;
        let pending = tokio_time::timeout(
            std_Duration::from_millis(50),
            rival_probe::probe_verdict(&mut slot),
        )
        .await;
        assert!(pending.is_err(), "an empty slot pends instead of firing");
    });
}

#[test]
fn shedding_a_beacon_closes_its_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let endpoint = loopback_endpoint().await;
        let beacon = dead_beacon(endpoint.clone()).await;

        beacon.shed();

        settle(&endpoint).await;
        assert!(endpoint.is_closed(), "`shed` must close, not just abort");
    });
}

#[test]
fn shed_then_resolves_when_the_endpoint_is_closed() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let endpoint = loopback_endpoint().await;
        let beacon = dead_beacon(endpoint.clone()).await;

        let closed = beacon.shed_then();
        assert!(!endpoint.is_closed(), "the close runs off the caller");
        closed.await.expect("the close task reports");

        assert!(
            endpoint.is_closed(),
            "the receiver resolves after the close, not before"
        );
    });
}

/// A relay that stopped answering leaves the close of the endpoint with no end. The receiver of a
/// shed resolves at the bound all the same, so that the end of the run waits for it at most that
/// long, and the handles that the close held go with it.
#[test]
fn a_shed_close_that_does_not_end_is_abandoned_at_the_bound() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lookup",
            "a close did not end in time",
        );
        let (held, held_watch): (oneshot::Sender<()>, _) = oneshot::channel();
        let closed =
            super::rendezvous::spawn_bounded_close(std_Duration::from_millis(50), async move {
                let _held = held;
                let never: future::Pending<()> = future::pending();
                never.await;
            });

        let resolved = time::timeout(std_Duration::from_secs(5), closed).await;

        assert!(
            matches!(resolved, Ok(Ok(()))),
            "the receiver did not resolve at the bound of a close that never ends: {resolved:?}"
        );
        assert!(
            matches!(held_watch.await, Err(oneshot::error::RecvError { .. })),
            "the handle that the abandoned close held was not dropped"
        );
    });
}

/// A close that ends in time resolves the receiver at its end, and the bound adds nothing.
#[test]
fn a_shed_close_that_ends_in_time_resolves_at_its_end() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let closed = super::rendezvous::spawn_bounded_close(std_Duration::from_secs(60), async {});

        let resolved = time::timeout(std_Duration::from_secs(5), closed).await;

        assert!(
            matches!(resolved, Ok(Ok(()))),
            "a close that ended did not resolve the receiver: {resolved:?}"
        );
    });
}

#[test]
fn shed_and_wait_closes_before_it_returns() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let endpoint = loopback_endpoint().await;
        let beacon = dead_beacon(endpoint.clone()).await;

        beacon.shed_and_wait().await;

        // No settling: the whole point of the awaited form is that the close
        // has happened by the time the departure path moves on.
        assert!(
            endpoint.is_closed(),
            "the awaited shed must finish the close"
        );
    });
}

#[test]
fn clearing_a_dead_beacon_closes_its_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        // The slot is not cleared with `*current = None`. The co-host task
        // ending says nothing about the endpoint, so a plain drop abandons a
        // live socket — iroh's `Endpoint dropped without calling
        // Endpoint::close`, and peers linked to a corpse until the QUIC idle
        // timeout.
        let endpoint = loopback_endpoint().await;
        let mut slot = Some(dead_beacon(endpoint.clone()).await);

        assert!(releasable(&mut slot), "a dead beacon frees the slot");
        assert!(slot.is_none(), "and is cleared out of it");

        settle(&endpoint).await;
        assert!(
            endpoint.is_closed(),
            "the dead beacon's endpoint must be closed, not dropped"
        );
    });
}

#[test]
fn a_live_beacon_keeps_the_slot_and_its_endpoint() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let endpoint = loopback_endpoint().await;
        let mut slot = Some(Rendezvous {
            task: task::spawn(future::pending()),
            monitor: None,
            endpoint: endpoint.clone(),
            arrivals: mpsc::channel(1).1,
            released: false,
            republished: 0,
            contest: super::HolderContest::default(),
            generation: lookup::Generation::next(),
            doors: None,
        });

        assert!(!releasable(&mut slot), "a live beacon is not releasable");
        assert!(slot.is_some(), "and is left alone");
        assert!(!endpoint.is_closed(), "its endpoint stays open");
        endpoint.close().await;
    });
}

/// The peer dials its co-hosted rendezvous (its bootstrap, or a re-graft),
/// so the rendezvous must not dial back. Two dials open two connections;
/// iroh-gossip keeps the newer one and stops reading the older, and a
/// `Join` or `Neighbor` already sent on the older one is lost. Only one
/// side then lists the other as a neighbor, and the rendezvous forwards
/// nothing to its own peer. Here the peer never dials, so any link can
/// only be the rendezvous dialing it.
#[test]
fn a_rendezvous_does_not_dial_its_own_peer() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use futures_util::StreamExt as _;
        use iroh_gossip::Event;

        let port = testing::free_udp_port();
        let mut params = public_params();
        params.bind_ports = vec![port];

        let peer = loopback_endpoint().await;
        let (gossip, router, _book) = lookup::build_mesh(
            peer.clone(),
            tuning::MAX_CONNECTIONS,
            None,
            None,
            PathGate::SelectedOnly,
            habilis_network_iroh_transport_util::ProtocolSet::default(),
            lookup::GatePolicy {
                relay_transport: false,
                needs_session: false,
            },
        );
        let (_sender, mut receiver) = gossip
            .subscribe(params.topic_id, Vec::new())
            .await
            .expect("subscribe without a bootstrap")
            .split();

        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        assert!(
            claim::ensure(&params, &peer, &book, &mut beacon, None, &mut probe).await,
            "a free ladder rung is claimed"
        );

        let first_neighbor = tokio_time::timeout(std_Duration::from_secs(2), async {
            loop {
                match receiver.next().await {
                    Some(Ok(Event::NeighborUp(id))) => return id,
                    Some(
                        Ok(Event::NeighborDown(_) | Event::Received(_) | Event::Lagged | _)
                        | Err(_),
                    ) => {}
                    None => {
                        let forever: future::Pending<()> = future::pending();
                        forever.await;
                    }
                }
            }
        })
        .await;

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        let _ = router.shutdown().await;
        assert!(
            first_neighbor.is_err(),
            "the rendezvous dialed its own peer (neighbor {}); with the peer dialing it too, the pair opens two connections and one side's Join is lost",
            first_neighbor.map_or_else(|_| String::new(), |id| id.fmt_short().to_string())
        );
    });
}

/// On a public mesh with no relay rung nothing names the rendezvous for a
/// lookup to find, yet the holder's own peer is the one that must dial it
/// (the rendezvous never dials its peer). With every lookup off, only the
/// address the claim hands the peer lets the holder's re-graft reach it.
#[test]
fn a_holder_reaches_its_own_public_rendezvous_without_lookups() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use futures_util::StreamExt as _;
        use iroh_gossip::Event;

        let params = public_params();
        let peer = loopback_endpoint().await;
        let (gossip, router, _book) = lookup::build_mesh(
            peer.clone(),
            tuning::MAX_CONNECTIONS,
            None,
            None,
            PathGate::SelectedOnly,
            habilis_network_iroh_transport_util::ProtocolSet::default(),
            lookup::GatePolicy {
                relay_transport: false,
                needs_session: false,
            },
        );
        let (sender, mut receiver) = gossip
            .subscribe(params.topic_id, Vec::new())
            .await
            .expect("subscribe without a bootstrap")
            .split();

        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        assert!(
            claim::ensure(&params, &peer, &book, &mut beacon, None, &mut probe).await,
            "a public rendezvous is claimed when no probe is asked for"
        );
        sender
            .join_peers(vec![params.id])
            .await
            .expect("ask the gossip to join the rendezvous");
        let linked = tokio_time::timeout(std_Duration::from_secs(5), async {
            loop {
                match receiver.next().await {
                    Some(Ok(Event::NeighborUp(id))) if id == params.id => return,
                    Some(
                        Ok(
                            Event::NeighborUp(_)
                            | Event::NeighborDown(_)
                            | Event::Received(_)
                            | Event::Lagged
                            | _,
                        )
                        | Err(_),
                    ) => {}
                    None => {
                        let forever: future::Pending<()> = future::pending();
                        forever.await;
                    }
                }
            }
        })
        .await
        .is_ok();

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        let _ = router.shutdown().await;
        assert!(
            linked,
            "the holder never reached its own rendezvous: nothing registered its address, and with every lookup off nothing can resolve it"
        );
    });
}

/// The holder learns who links to its beacon. The re-check of a holder that knows no member
/// is an hour or two out, and a member that arrives is the sign that it must look sooner.
#[test]
fn a_member_that_links_to_the_beacon_is_reported_to_its_holder() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use futures_util::StreamExt as _;
        use iroh_gossip::Event;

        let params = public_params();
        let peer = loopback_endpoint().await;
        let (gossip, router, _book) = lookup::build_mesh(
            peer.clone(),
            tuning::MAX_CONNECTIONS,
            None,
            None,
            PathGate::SelectedOnly,
            habilis_network_iroh_transport_util::ProtocolSet::default(),
            lookup::GatePolicy {
                relay_transport: false,
                needs_session: false,
            },
        );
        let (sender, mut receiver) = gossip
            .subscribe(params.topic_id, Vec::new())
            .await
            .expect("subscribe without a bootstrap")
            .split();

        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;
        assert!(
            claim::ensure(&params, &peer, &book, &mut beacon, None, &mut probe).await,
            "a public rendezvous is claimed when no probe is asked for"
        );
        sender
            .join_peers(vec![params.id])
            .await
            .expect("ask the gossip to join the rendezvous");
        let linked = tokio_time::timeout(std_Duration::from_secs(5), async {
            loop {
                match receiver.next().await {
                    Some(Ok(Event::NeighborUp(id))) if id == params.id => return,
                    Some(
                        Ok(
                            Event::NeighborUp(_)
                            | Event::NeighborDown(_)
                            | Event::Received(_)
                            | Event::Lagged
                            | _,
                        )
                        | Err(_),
                    ) => {}
                    None => {
                        let forever: future::Pending<()> = future::pending();
                        forever.await;
                    }
                }
            }
        })
        .await
        .is_ok();
        let mut arrivals = Vec::new();
        if let Some(held) = beacon.as_mut() {
            let _ = tokio_time::timeout(std_Duration::from_secs(2), async {
                while arrivals.is_empty() {
                    arrivals.extend(held.take_arrivals());
                    tokio_time::sleep(std_Duration::from_millis(20)).await;
                }
            })
            .await;
        }

        if let Some(held) = beacon.take() {
            held.shed_and_wait().await;
        }
        let _ = router.shutdown().await;
        assert!(linked, "the member never linked to the beacon");
        assert!(
            arrivals.contains(&peer.id()),
            "the beacon did not report the member that linked to it"
        );
    });
}

/// Whether `done` became true within 5 s.
async fn becomes_true(mut done: impl FnMut() -> bool) -> bool {
    let started = Instant::now();
    while started.elapsed() < std_Duration::from_secs(5) {
        if done() {
            return true;
        }
        tokio_time::sleep(std_Duration::from_millis(20)).await;
    }
    false
}

/// **The rendezvous reaches each member that its holder knows.** It reads the address book of its holder: an address
/// that the holder learns later counts, and one that the holder drops does not.
#[test]
fn the_rendezvous_reaches_each_member_that_its_holder_knows() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{RungWatch, rendezvous_bind};

        let params = public_params();
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let member = loopback_endpoint().await;
        let (_gossip, router, _book) = lookup::build_mesh(
            member.clone(),
            tuning::MAX_CONNECTIONS,
            None,
            None,
            PathGate::SelectedOnly,
            habilis_network_iroh_transport_util::ProtocolSet::default(),
            lookup::GatePolicy {
                relay_transport: false,
                needs_session: false,
            },
        );
        let dropped = testing::endpoint_id(9);
        lookup::add_peer_addr(
            &book,
            iroh::EndpointAddr::new(dropped)
                .with_ip_addr(net::SocketAddr::from(([127, 0, 0, 1], 9))),
        );

        let (endpoint, lane) =
            rendezvous_bind::build_public_rendezvous_endpoint(&params, peer.id())
                .await
                .expect("bind a public rendezvous");
        let rungs = RungWatch::new(mpsc::unbounded_channel().0);
        let held = claim::finish_public_claim(&params, &peer, &book, &rungs, endpoint, lane, None);
        lookup::add_peer_addr(&book, member.addr());
        book.forget(dropped);
        let in_session = testing::endpoint_id(10);
        let session = habilis_network_iroh_webrtc_transport::custom_addr(in_session);
        lookup::add_peer_addr(
            &book,
            iroh::EndpointAddr::from_parts(in_session, [iroh::TransportAddr::Custom(session)]),
        );

        let reached = held.endpoint.connect(member.id(), iroh_gossip::ALPN).await;
        let refused = held.endpoint.connect(dropped, iroh_gossip::ALPN).await;
        let of_a_session = held.endpoint.connect(in_session, iroh_gossip::ALPN).await;

        held.shed_and_wait().await;
        let _ = router.shutdown().await;
        peer.close().await;
        assert!(
            reached.is_ok(),
            "the rendezvous reaches no member that its holder knows: {:?}",
            reached.err()
        );
        let refusal = refused.map(|_| ()).map_err(|error| error.to_string());
        assert!(
            matches!(&refusal, Err(text) if text.contains("No addressing information")),
            "the rendezvous keeps an address that its holder dropped: {refusal:?}"
        );
        let no_address = of_a_session.map(|_| ()).map_err(|error| error.to_string());
        assert!(
            matches!(&no_address, Err(text) if text.contains("No addressing information")),
            "the rendezvous tries a session address of its holder: {no_address:?}"
        );
    });
}

/// **A session with the rendezvous ends with the beacon that serves it.** The member that holds it can then offer one to
/// the next beacon.
#[test]
fn a_beacon_that_ends_ends_its_sessions() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{RungWatch, rendezvous_bind};
        use crate::transport::IceProfile;
        use crate::transport::webrtc::dial_signal;
        use crate::transport::webrtc::signal_deadlines::SignalDeadlines;

        let params = public_params();
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let (endpoint, lane) =
            rendezvous_bind::build_public_rendezvous_endpoint(&params, peer.id())
                .await
                .expect("bind a public rendezvous");
        let rungs = RungWatch::new(mpsc::unbounded_channel().0);
        let held = claim::finish_public_claim(&params, &peer, &book, &rungs, endpoint, lane, None);

        let member = loopback_endpoint().await;
        let sessions = lookup::build_webrtc_handle(member.id());
        dial_signal::dial_signal_with(
            &member,
            &lookup::address_book(&member),
            held.endpoint.addr(),
            &sessions,
            SignalDeadlines::DEFAULT,
            IceProfile { host_only: true },
        )
        .await
        .expect("a session with the rendezvous");
        let held_before = sessions.has_session(&params.id);

        held.shed_and_wait().await;
        let ended = becomes_true(|| !sessions.has_session(&params.id)).await;

        member.close().await;
        peer.close().await;
        assert!(
            held_before,
            "the member holds a session with the rendezvous"
        );
        assert!(ended, "the session outlives the beacon that served it");
    });
}

/// A member of the mesh that links to the rendezvous at `rendezvous`, as the others of a mesh do.
async fn member_at(
    params: &RendezvousParams,
    rendezvous: iroh::EndpointAddr,
) -> (Endpoint, Router, impl Sized) {
    let endpoint = loopback_endpoint().await;
    let (gossip, router, book) = lookup::build_mesh(
        endpoint.clone(),
        tuning::MAX_CONNECTIONS,
        None,
        None,
        PathGate::SelectedOnly,
        habilis_network_iroh_transport_util::ProtocolSet::default(),
        lookup::GatePolicy {
            relay_transport: false,
            needs_session: false,
        },
    );
    let (sender, receiver) = gossip
        .subscribe(params.topic_id, Vec::new())
        .await
        .expect("subscribe without a bootstrap")
        .split();
    lookup::add_peer_addr(&book, rendezvous);
    sender
        .join_peers(vec![params.id])
        .await
        .expect("ask the gossip to join the rendezvous");
    (endpoint, router, (gossip, sender, receiver))
}

/// Fill `table` with the sessions of other peers, up to the most that it holds: 2 for each place.
fn fill_the_table(table: &SignalAdmission) {
    for other in 0..2 * table.cap() {
        let seed = u8::try_from(100 + other).expect("a seed of 1 byte");
        table.note_success(testing::endpoint_id(seed));
    }
}

/// Link a member, which has its other links, to a public rendezvous with a full table. Let the member leave the
/// rendezvous, and run `watch` with the table of the rendezvous and the id of the member.
async fn after_a_member_left_a_full_rendezvous<T>(
    watch: impl AsyncFnOnce(&SignalAdmission, EndpointId) -> T,
) -> T {
    use super::{RungWatch, rendezvous_bind};
    use iroh_gossip::Event;
    use n0_future::StreamExt as _;

    let params = public_params();
    let peer = loopback_endpoint().await;
    let (gossip, router, _book) = lookup::build_mesh(
        peer.clone(),
        tuning::MAX_CONNECTIONS,
        None,
        None,
        PathGate::SelectedOnly,
        habilis_network_iroh_transport_util::ProtocolSet::default(),
        lookup::GatePolicy {
            relay_transport: false,
            needs_session: false,
        },
    );
    let topic = gossip
        .subscribe(params.topic_id, Vec::new())
        .await
        .expect("subscribe without a bootstrap");
    let (sender, mut receiver) = topic.split();

    let (endpoint, lane) =
        rendezvous_bind::build_public_rendezvous_endpoint(&params, testing::endpoint_id(9))
            .await
            .expect("bind a public rendezvous");
    let table = lane
        .as_ref()
        .expect("a public rendezvous has a lane")
        .1
        .clone();
    let book = lookup::address_book(&peer);
    let rungs = RungWatch::new(mpsc::unbounded_channel().0);
    let mut held = claim::finish_public_claim(&params, &peer, &book, &rungs, endpoint, lane, None);

    sender
        .join_peers(vec![params.id])
        .await
        .expect("ask the gossip to join the rendezvous");
    let linked = becomes_true(|| held.take_arrivals().contains(&peer.id())).await;
    // The product lets a member leave the rendezvous only with this many member links, and a member with no other
    // link comes back to it.
    let rendezvous = book
        .info_of(params.id)
        .expect("the address of the rendezvous")
        .into_endpoint_addr();
    let mut others = Vec::new();
    for _ in 0..tuning::RENDEZVOUS_RELEASE_LINKS {
        others.push(member_at(&params, rendezvous.clone()).await);
    }
    let mut ids = Vec::new();
    for (other, ..) in &others {
        lookup::add_peer_addr(&book, other.addr());
        ids.push(other.id());
    }
    sender
        .join_peers(ids.clone())
        .await
        .expect("ask the gossip to join the other members");
    let mut up = Vec::new();
    let _: Result<(), _> = tokio_time::timeout(std_Duration::from_secs(10), async {
        while up.len() < ids.len()
            && let Some(event) = receiver.next().await
        {
            if let Ok(Event::NeighborUp(id)) = event
                && ids.contains(&id)
                && !up.contains(&id)
            {
                up.push(id);
            }
        }
    })
    .await;
    table.note_success(peer.id());
    fill_the_table(&table);
    let kept = table.lock().ceiling.holds(peer.id());

    sender
        .leave_peers(vec![params.id])
        .await
        .expect("ask the gossip to leave the rendezvous");
    let seen = watch(&table, peer.id()).await;

    held.shed_and_wait().await;
    for (other, other_router, ..) in others {
        let _ = other_router.shutdown().await;
        other.close().await;
    }
    let _ = router.shutdown().await;
    assert!(linked, "the member never linked to the rendezvous");
    assert!(kept, "the rendezvous evicted a member that is linked to it");
    assert_eq!(up.len(), ids.len(), "the other member links of the member");
    seen
}

/// **The rendezvous gives up no live link for a newcomer.** A member can have no other link. When the table is full, a
/// member that left gives its place.
#[test]
fn a_full_rendezvous_keeps_its_links_and_takes_the_place_of_a_member_that_left() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let freed = after_a_member_left_a_full_rendezvous(async |table, member| {
            becomes_true(|| {
                fill_the_table(table);
                !table.lock().ceiling.holds(member)
            })
            .await
        })
        .await;
        assert!(freed, "a member that left holds its place in a full table");
    });
}

/// **The link of a member that left the rendezvous closes, and stays closed.** The member left to give up that link.
#[test]
#[ignore = "the rendezvous must not open a link again to a member that left it"]
fn the_link_of_a_member_that_left_the_rendezvous_stays_closed() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let changes = after_a_member_left_a_full_rendezvous(async |table, member| {
            // Long enough for gossip to ask a released member more than 1 time again.
            let left = Instant::now();
            let mut changes: Vec<(std_Duration, bool)> = Vec::new();
            while left.elapsed() < std_Duration::from_secs(130) {
                let live = table.has_live_connection(member);
                if changes.last().is_none_or(|&(_, was)| was != live) {
                    changes.push((left.elapsed(), live));
                }
                tokio_time::sleep(std_Duration::from_millis(50)).await;
            }
            changes
        })
        .await;
        // The gossip closes a connection only some seconds after its last stream, see `RETIRE_GRACE` of `iroh-gossip`.
        assert!(
            matches!(changes[..], [(_, true), (closed, false)] if closed <= std_Duration::from_secs(15)),
            "the link of the member after the leave, at each change: {changes:?}"
        );
    });
}

/// **The rendezvous keeps the session of its holder from the attach on.** The link of the holder joins the rendezvous
/// to the mesh, and it comes up a moment after the session. Newcomers that fill the table in that moment evict each
/// other.
#[test]
fn the_rendezvous_keeps_the_session_of_its_holder_before_the_link_is_up() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::rendezvous_bind;

        let holder = testing::endpoint_id(9);
        let (endpoint, lane) =
            rendezvous_bind::build_public_rendezvous_endpoint(&public_params(), holder)
                .await
                .expect("bind a public rendezvous");
        let table = lane.expect("a public rendezvous has a lane").1;
        let newcomer = testing::endpoint_id(10);

        table.note_success(holder);
        table.note_success(newcomer);
        fill_the_table(&table);

        let held = table.lock().ceiling.session_peers();
        endpoint.close().await;
        assert!(
            held.contains(&holder),
            "the rendezvous evicted the session of its holder, whose link was not up yet"
        );
        assert!(
            !held.contains(&newcomer),
            "the table is over its cap: a newcomer with no link keeps its session"
        );
    });
}

#[test]
fn ensure_starts_the_probe_instead_of_waiting_for_it() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        // `ensure` runs on the sole event loop, so it must not block on the
        // probe: a block for the full `HEAL_PROBE` outlasts the 3s budget of
        // `Node::leave`, and the graceful `Left` is never sent.
        let params = public_params();
        let peer = loopback_endpoint().await;
        let book = lookup::address_book(&peer);
        let mut beacon = None;
        let mut probe = None;

        let started = Instant::now();
        let claimed = claim::ensure(
            &params,
            &peer,
            &book,
            &mut beacon,
            Some(ask_before_claim()),
            &mut probe,
        )
        .await;
        let elapsed = started.elapsed();

        // The structural assertion, not the clock, is what pins this: a call
        // that *waited* would have consumed the verdict and left the slot
        // empty. The timing bound below is only a coarse backstop — on
        // loopback the dial fails fast, so a blocking `ensure` would still
        // return quickly here.
        assert!(
            probe.is_some(),
            "ensure must leave the probe running, not await it"
        );
        assert!(
            !claimed,
            "and claim nothing on the strength of a probe it never read"
        );
        assert!(beacon.is_none(), "and stand no beacon up");
        assert!(
            elapsed < std_Duration::from_secs(1),
            "ensure must return without waiting out the probe, took {elapsed:?}"
        );

        // A second call must not stack a second probe answering the same
        // question at the same cost.
        let before = Instant::now();
        assert!(
            !claim::ensure(
                &params,
                &peer,
                &book,
                &mut beacon,
                Some(ask_before_claim()),
                &mut probe
            )
            .await,
            "ensure starts the probe instead of waiting for it"
        );
        assert!(
            before.elapsed() < std_Duration::from_secs(1),
            "and neither must the next tick"
        );

        if let Some(probe) = probe.take() {
            probe.abort_and_close().await;
        }
        peer.close().await;
    });
}

/// A rung probe that the watch starts owns an endpoint until the probe closes it. Dropping the
/// runtime with the probe out drops that endpoint open, so the owner finishes the watch first.
#[cfg(feature = "host")]
#[test]
fn a_rung_watch_that_asks_and_then_finishes_leaves_no_open_endpoint() {
    let _guard = ::habilis_network_test_tracing::init();
    let silent = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a free loopback port");
    let port = silent.local_addr().expect("its address").port();
    let params = public_params();
    let errors = testing::errors_through_runtime_drop(async {
        let (reports, _arrivals) = mpsc::unbounded_channel();
        let mut rungs = super::RungWatch::new(reports);
        rungs.ask(&params, SecretKey::generate().public(), port, false);
        // Let the probe bind its endpoint and start its dial on the silent rung.
        time::sleep(std_Duration::from_millis(200)).await;
        rungs.finish().await;
    });
    drop(silent);
    assert!(
        !errors.contains("Endpoint dropped without calling"),
        "the probe's endpoint reached the runtime drop open:\n{errors}"
    );
}

/// The ports that the book of `peer` holds for the endpoint `id`.
fn booked_rungs(book: &AddressBook, id: EndpointId) -> Vec<u16> {
    let info: Option<EndpointInfo> = book.info_of(id);
    let Some(info) = info else {
        return Vec::new();
    };
    info.ip_addrs().map(net::SocketAddr::port).collect()
}

/// A holder prober reuses one endpoint while the relay rung is unchanged, retires it cleanly when
/// the rung changes, and closes cleanly on shutdown without dropping an open endpoint.
#[cfg(feature = "host")]
#[test]
fn a_holder_prober_reuses_one_endpoint_across_probes_and_closes_on_retire() {
    let _guard = ::habilis_network_test_tracing::init();
    let errors = testing::errors_through_runtime_drop(async {
        let params = public_params();
        let endpoint = rival_probe::build_prober(&params, ProbePurpose::OfHolder)
            .await
            .expect("build prober");
        let id = endpoint.id();
        let mut prober = super::HolderProber::default();
        let mut closes = Vec::new();

        prober.store(None, endpoint, &mut closes);
        assert!(closes.is_empty(), "first store closes nothing");
        let first = prober
            .for_rung(None, &mut closes)
            .expect("reused endpoint is returned for matching rung");
        assert_eq!(first.id(), id, "same endpoint id on reuse");
        let second = prober
            .for_rung(None, &mut closes)
            .expect("reused endpoint stays available across probes");
        assert_eq!(second.id(), id, "same endpoint id on second reuse");
        drop((first, second));

        let other_rung: iroh::RelayUrl = "https://relay.example.com/"
            .parse()
            .expect("valid relay url");
        assert!(
            prober.for_rung(Some(&other_rung), &mut closes).is_none(),
            "rung change retires the cached endpoint"
        );
        assert_eq!(closes.len(), 1, "retired endpoint close is queued");
        for closed in closes {
            let _ = closed.await;
        }
        prober.close().await;
    });
    assert!(
        !errors.contains("Endpoint dropped without calling"),
        "a holder prober endpoint reached runtime drop open:\n{errors}"
    );
}

/// **A probe answers at once, and closes its prober after that.** Nobody serves the id on the relay, so the
/// close of the prober waits for a peer that is not there. A member that got the answer after that close
/// claimed on a reading some seconds old, beside another member that had claimed by then.
#[cfg(feature = "host")]
#[test]
fn a_probe_answers_before_its_prober_is_closed() {
    use crate::lookup::test_relay;
    use crate::protocol::meshes::RelayChoice;

    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        4,
        async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone().into()]));
            params.bootstrap_relay = Some(relay);
            let node = SecretKey::generate().public();

            let mut probe = spawn_rival_probe(&params, node, ask_before_claim())
                .await
                .expect("the prober binds");
            let answer = (&mut probe.rx).await.expect("the probe answers");
            let closed = probe.task.is_finished() || probe.endpoints[0].is_closed();
            probe.abort_and_close().await;

            assert_eq!(
                answer,
                WhoAnswer::Unknown(Cause::NoConnection),
                "nobody serves the id"
            );
            assert!(!closed, "the answer waited for the close of the prober");
        },
    );
}

/// **A reused holder prober must still see a rival that claimed the rendezvous on the relay.**
/// If the reused prober kept IP transports enabled, probe 1's hole-punching would cache our own
/// beacon's local UDP address in `MagicSock` and probe 2 would answer `Ours` over localhost UDP
/// instead of traversing the relay to the rival.
#[cfg(feature = "host")]
#[test]
fn a_reused_holder_prober_sees_a_rival_that_claimed_on_the_relay_after_ours() {
    use crate::lookup::test_relay;

    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        4,
        async {
            ::habilis_network_test_tracing::expect_warn(
                "iroh::socket::transports::relay::actor",
                "Another endpoint connected with the same endpoint id",
            );
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(testing::custom_relays(slice::from_ref(&relay)));
            params.bootstrap_relay = Some(relay.clone());

            let peer_a = loopback_endpoint().await;
            let book_a = lookup::address_book(&peer_a);
            let mut beacon_a = None;
            assert!(
                claim::claim(&params, &peer_a, &book_a, &mut beacon_a).await,
                "beacon A claims the rendezvous on the relay"
            );
            let Some(ref held_a) = beacon_a else {
                panic!("beacon A was claimed");
            };
            let _ =
                n0future_time::timeout(std_Duration::from_secs(5), held_a.endpoint.online()).await;
            let lookups_a = held_a.endpoint.address_lookup().expect("beacon A lookups");
            let services_a: AddressLookupServices = lookups_a.clone();
            let own_a = held_a.endpoint.addr().addrs;

            // Probe 1 via HolderProber: binds endpoint, sees Beacon A (`Ours`), caches it.
            let mut holder_prober = super::HolderProber::default();
            let mut closes = Vec::new();
            let slot_1 = holder_prober.prepare(params.bootstrap_relay.as_ref(), &mut closes);
            let mut probe_1 = super::spawn_holder_probe_with(
                &params,
                peer_a.id(),
                ask_of_holder(),
                own_a.clone(),
                services_a.clone(),
                Some(slot_1),
            )
            .await;
            let (_, answer_1) = super::probe_outcome_closed(&mut probe_1).await.into_parts();
            assert_eq!(answer_1, WhoAnswer::Ours, "probe 1 sees beacon A as Ours");
            holder_prober.accept_pending(params.bootstrap_relay.as_ref(), &mut closes);
            assert!(
                holder_prober
                    .for_rung(params.bootstrap_relay.as_ref(), &mut closes)
                    .is_some(),
                "probe 1 cached the reusable prober endpoint"
            );

            // Now Beacon B claims the same rendezvous id on the same relay (taking over the relay slot).
            let peer_b = loopback_endpoint().await;
            let book_b = lookup::address_book(&peer_b);
            let mut beacon_b = None;
            assert!(
                claim::claim(&params, &peer_b, &book_b, &mut beacon_b).await,
                "beacon B claims the rendezvous on the same relay"
            );
            let Some(ref held_b) = beacon_b else {
                panic!("beacon B was claimed");
            };
            let _ =
                n0future_time::timeout(std_Duration::from_secs(5), held_b.endpoint.online()).await;

            // Probe 2 reusing the cached HolderProber MUST traverse the relay and see Rival(peer_b).
            let slot_2 = holder_prober.prepare(params.bootstrap_relay.as_ref(), &mut closes);
            let mut probe_2 = super::spawn_holder_probe_with(
                &params,
                peer_a.id(),
                ask_of_holder(),
                own_a,
                services_a,
                Some(slot_2),
            )
            .await;
            let (_, answer_2) = super::probe_outcome_closed(&mut probe_2).await.into_parts();

            holder_prober.close().await;
            for closed in closes {
                let _ = closed.await;
            }
            if let Some(beacon) = beacon_a.take() {
                beacon.shed_and_wait().await;
            }
            if let Some(beacon) = beacon_b.take() {
                beacon.shed_and_wait().await;
            }
            peer_a.close().await;
            peer_b.close().await;

            assert!(
                matches!(answer_2, WhoAnswer::Rival(rival, _) if rival == peer_b.id()),
                "reused holder prober must see the rival on the relay, not our own cached local UDP: {answer_2:?}"
            );
        },
    );
}

/// **An off-loop public rendezvous bind closes its endpoint cleanly on teardown or stale drop.**
#[cfg(feature = "host")]
#[test]
fn a_pending_rendezvous_bind_finishes_off_loop_and_aborts_cleanly_on_teardown() {
    let _guard = ::habilis_network_test_tracing::init();
    let errors = testing::errors_through_runtime_drop(async {
        let params = public_params();
        let node = SecretKey::generate().public();

        // 1. Happy path: completes off-loop and hands back the bound endpoint + lane.
        let mut pending = Some(super::spawn_public_bind(
            &params,
            node,
            super::BindKind::Claim,
        ));
        let outcome = super::bind_outcome(&mut pending).await;
        assert!(pending.is_none(), "bind_outcome clears the pending slot");
        assert_eq!(outcome.kind, super::BindKind::Claim, "preserves bind kind");
        assert!(!outcome.stale, "fresh bind is not stale");
        let (endpoint, _lane) = outcome.built.expect("public bind builds an endpoint");
        endpoint.close().await;

        // 2. Teardown path: abort_and_close drains and closes even if the bind already finished.
        let mut cancelled = super::spawn_public_bind(&params, node, super::BindKind::Rebind);
        cancelled.mark_stale();
        // Give the bind task a moment to complete and send into rx before abort_and_close runs.
        n0future_time::sleep(std_Duration::from_millis(200)).await;
        cancelled.abort_and_close().await;
    });
    assert!(
        !errors.contains("Endpoint dropped without calling"),
        "a pending rendezvous bind reached runtime drop with an open endpoint:\n{errors}"
    );
}

/// A dial that reaches a rendezvous before its router runs waits for it, and does not read as
/// another service.
#[test]
fn a_dial_that_comes_before_the_router_is_answered_after_it() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let port = testing::free_udp_port();
        let params = RendezvousParams {
            bind_ports: vec![port],
            ..public_params()
        };
        let peer = lookup::build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            lookup::TransportHandles::default(),
        )
        .await
        .expect("a member endpoint");
        let walk = super::rendezvous_bind::build_rendezvous_endpoint(
            &params,
            &peer,
            &lookup::address_book(&peer),
            &mut super::RungWatch::detached(),
        )
        .await;
        let super::Walk::Bound(endpoint, _) = walk else {
            panic!("the walk binds the free rung");
        };
        let prober = lookup::build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            lookup::TransportHandles::default(),
        )
        .await
        .expect("a prober");
        let address = iroh::EndpointAddr::new(params.id)
            .with_ip_addr((net::Ipv4Addr::LOCALHOST, port).into());
        let dialer = prober.clone();
        let dial = task::spawn(async move {
            lookup::probe_answer(&dialer, address, std_Duration::from_secs(10)).await
        });
        tokio_time::sleep(std_Duration::from_millis(300)).await;
        let router: Router = Router::builder(endpoint.clone())
            .accept(GOSSIP_ALPN, Gossip::builder().spawn(endpoint))
            .spawn();

        let answer = dial.await.expect("the dial ends");
        let _ = router.shutdown().await;
        prober.close().await;
        peer.close().await;
        assert_eq!(
            answer,
            lookup::ProbeAnswer::Ours,
            "the dial waited for the router and met our protocol"
        );
    });
}

/// **A slow close of a prober holds the end of the run for [`tuning::RENDEZVOUS_CLOSE`] at most, and
/// still runs to its end.** The answer of the probe goes out before the close, so the run can end
/// while the close goes on, and `Node::leave` has room for one such budget only.
#[test]
fn a_slow_close_of_a_prober_ends_the_wait_at_the_bound_and_goes_on() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        tokio_time::pause();
        let close_takes = tuning::RENDEZVOUS_CLOSE * 3;
        let started = tokio_time::Instant::now();
        let (closing, closed) = oneshot::channel();
        let task = tokio_task::spawn(rival_probe::close_and_tell(
            tokio_time::sleep(close_takes),
            closing,
        ));

        let _ = closed.await;
        assert_eq!(
            started.elapsed().as_secs(),
            tuning::RENDEZVOUS_CLOSE.as_secs(),
            "the wait for a slow close ends at the bound"
        );

        task.await.expect("the close task ends");
        assert!(
            started.elapsed() >= close_takes,
            "the close was cut short at {:?}",
            started.elapsed()
        );
    });
}
