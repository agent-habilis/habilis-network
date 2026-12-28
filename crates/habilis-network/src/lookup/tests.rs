use super::{GatePolicy, TransportOpts, build_peer_endpoint};
#[cfg(feature = "host")]
use crate::protocol::meshes::RelayChoice;
use crate::protocol::meshes::{LookupOpts, TransportPolicy};
use crate::testing;
#[cfg(feature = "host")]
use crate::transport::{PathGate, PayloadPath};
#[cfg(feature = "host")]
use std::collections::HashSet;

#[cfg(feature = "host")]
use crate::lookup::AddressBook;
use crate::transport::webrtc;
#[cfg(feature = "host")]
use iroh::endpoint;
#[cfg(feature = "host")]
use iroh::endpoint::presets;
#[cfg(all(feature = "host", feature = "mdns"))]
use iroh::endpoint_info;
#[cfg(all(feature = "host", feature = "mdns"))]
use iroh_gossip::api;
#[cfg(all(feature = "host", feature = "mdns"))]
use iroh_gossip::proto;
use n0_future::{task, time};
#[cfg(all(feature = "host", feature = "mdns"))]
use std::io;
use std::net;
use std::time::Duration as std_Duration;
#[cfg(feature = "host")]
use tokio::sync::mpsc;
#[cfg(feature = "host")]
use tokio::time as tokio_time;
/// The service of a mesh follows its topic (the topic id folds in the password: two rooms of one name with two
/// passwords are two topics), and its name fits the 15 characters that DNS-SD takes. The endpoints of no mesh share
/// one service, and a member endpoint has none at its bind.
#[cfg(all(feature = "host", feature = "mdns"))]
#[test]
fn the_lan_service_follows_the_topic() {
    use super::LanService;

    let _guard = ::habilis_network_test_tracing::init();
    let of = |byte| LanService::Mesh(proto::TopicId::from_bytes([byte; 32])).name();

    assert_eq!(of(1), of(1), "one topic has one service");
    assert_ne!(of(1), of(2), "two topics have two services");
    assert_ne!(
        LanService::NoMesh.name(),
        of(1),
        "a mesh does not use the service of the endpoints of no mesh"
    );
    assert_eq!(
        LanService::OfTheMember.name(),
        None,
        "a member endpoint speaks in no service at its bind"
    );
    let names: Vec<String> = [LanService::NoMesh.name(), of(1)]
        .into_iter()
        .flatten()
        .collect();
    let fits = |name: &String| {
        let plain = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-';
        name.len() <= 15 && name.bytes().all(plain)
    };
    assert!(
        names.iter().all(fits),
        "a name that DNS-SD refuses: {names:?}"
    );
}

/// Only a record with the mark of a member is one: a beacon, a probe and an underlay speak in the service too.
#[cfg(all(feature = "host", feature = "mdns"))]
#[test]
fn only_a_marked_record_is_a_member() {
    let _guard = ::habilis_network_test_tracing::init();
    let user = |text: &str| -> endpoint_info::UserData { text.parse().expect("fits") };

    assert!(
        super::mdns::is_member(Some(&user(super::mdns::MEMBER_MARK))),
        "a record with the mark is not a member"
    );
    assert!(
        !super::mdns::is_member(Some(&user("republish-1"))),
        "the record of a beacon is a member"
    );
    assert!(
        !super::mdns::is_member(None),
        "a record with no user data is a member"
    );
}

/// R2 (the forwarder's filter): a new id passes, the same record again does not, a changed record
/// does, and a `Gone` passes only for an id that was passed before.
#[cfg(all(feature = "host", feature = "mdns"))]
#[test]
fn the_forwarder_passes_news_only() {
    use std::collections::HashMap;

    use super::{LanEvent, mdns};

    let _guard = ::habilis_network_test_tracing::init();
    let id = iroh::SecretKey::generate().public();
    let stranger = iroh::SecretKey::generate().public();
    let at = |port: u16| {
        iroh::EndpointAddr::new(id)
            .with_ip_addr(net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)))
    };
    let mut known = HashMap::new();

    assert_eq!(
        mdns::news_only(LanEvent::Gone(stranger), &mut known),
        None,
        "a Gone for an id never passed ends here"
    );
    assert!(
        mdns::news_only(LanEvent::Seen(at(1)), &mut known).is_some(),
        "the forwarder passes a newly seen peer"
    );
    assert_eq!(
        mdns::news_only(LanEvent::Seen(at(1)), &mut known),
        None,
        "the same record again is the refresh, not news"
    );
    assert!(
        mdns::news_only(LanEvent::Seen(at(2)), &mut known).is_some(),
        "a changed record is news"
    );
    assert_eq!(
        mdns::news_only(LanEvent::Gone(id), &mut known),
        Some(LanEvent::Gone(id)),
        "the forwarder passes a peer that is gone"
    );
    assert_eq!(
        mdns::news_only(LanEvent::Gone(id), &mut known),
        None,
        "the forwarder drops a repeated gone event"
    );
}

/// A topic that no other process on the LAN has.
#[cfg(all(feature = "host", feature = "mdns"))]
fn own_topic() -> proto::TopicId {
    proto::TopicId::from_bytes(rand::random())
}

/// The endpoint of a member, on the LAN and with no other lookup.
#[cfg(all(feature = "host", feature = "mdns"))]
async fn lan_member(topic: proto::TopicId) -> (iroh::Endpoint, mpsc::Receiver<super::LanEvent>) {
    let lookups = LookupOpts::new(RelayChoice::Disabled).mdns(true);
    let handles = super::TransportHandles {
        lan_service: super::LanService::OfTheMember,
        ..super::TransportHandles::default()
    };
    let endpoint = super::build_endpoint(&lookups, None, None, Vec::new(), handles);
    let endpoint = endpoint.await.expect("a LAN endpoint");
    let events = join_lan(&endpoint, topic).await;
    (endpoint, events)
}

/// Open the LAN service of `topic` on `endpoint`, as a mesh does.
#[cfg(all(feature = "host", feature = "mdns"))]
async fn join_lan(
    endpoint: &iroh::Endpoint,
    topic: proto::TopicId,
) -> mpsc::Receiver<super::LanEvent> {
    let lookups = LookupOpts::new(RelayChoice::Disabled).mdns(true);
    let contacts = super::lan_contacts(endpoint, &lookups, topic).await;
    let contacts = contacts.expect("the LAN service of the mesh opens");
    contacts.expect("the lookups have mDNS")
}

/// An injected endpoint can carry more than 1 mesh. It is a member on the LAN in each of them, and no more in one that
/// it left.
#[cfg(all(feature = "host", feature = "mdns"))]
#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --nocapture"]
fn an_endpoint_of_2_meshes_is_a_member_in_each_until_it_leaves() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let topics = [own_topic(), own_topic()];
        let (shared, first) = lan_member(topics[0]).await;
        let second = join_lan(&shared, topics[1]).await;
        let is_heard_in = async |topic, limit| {
            let (other, mut events) = lan_member(topic).await;
            let heard = async {
                while let Some(event) = events.recv().await {
                    if matches!(event, super::LanEvent::Seen(address) if address.id == shared.id())
                    {
                        break;
                    }
                }
            };
            let heard = tokio_time::timeout(limit, heard).await.is_ok();
            other.close().await;
            heard
        };
        let limit = std_Duration::from_secs(10);
        let in_each = [
            is_heard_in(topics[0], limit).await,
            is_heard_in(topics[1], limit).await,
        ];

        drop(first);
        let after_the_leave = [
            is_heard_in(topics[0], limit).await,
            is_heard_in(topics[1], limit).await,
        ];
        drop(second);
        shared.close().await;

        assert_eq!(
            in_each,
            [true, true],
            "[first, second] mesh of the endpoint"
        );
        assert_eq!(
            after_the_leave,
            [false, true],
            "[first, second] mesh after the endpoint left the first"
        );
    });
}

/// R3: two members of one mesh and a stranger of another, all on the LAN with mDNS and no
/// beacon at all. The members hear each other through the mDNS stream, graft each other, and
/// become gossip neighbors; the stranger is never reported. The test runs on a host that sends
/// multicast; where it cannot, nothing is discovered and the test fails on the deadline, which
/// the slot reports as VOID for fix C, never as green.
#[cfg(all(feature = "host", feature = "mdns"))]
#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --nocapture"]
fn two_members_on_the_lan_link_with_no_beacon() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            use std::io::Write as _;
            use std::time::{Duration, Instant};

            use futures_util::StreamExt as _;
            use iroh_gossip::api::Event;

            use iroh::Endpoint;
            use iroh::protocol::Router;
            use iroh_gossip::net::{GOSSIP_ALPN, Gossip};

            use super::{AddressBook, LanEvent, add_peer_addr, address_book};

            struct Member {
                endpoint: Endpoint,
                book: AddressBook,
                sender: api::GossipSender,
                receiver: api::GossipReceiver,
                events: mpsc::Receiver<LanEvent>,
                _router: Router,
            }

            async fn member(topic: proto::TopicId) -> Member {
                let (endpoint, events) = lan_member(topic).await;
                let gossip = Gossip::builder().spawn(endpoint.clone());
                let router_builder =
                    Router::builder(endpoint.clone()).accept(GOSSIP_ALPN, gossip.clone());
                let router = router_builder.spawn();
                let (sender, receiver) = gossip
                    .subscribe(topic, Vec::new())
                    .await
                    .expect("subscribe without a bootstrap")
                    .split();
                Member {
                    book: address_book(&endpoint),
                    endpoint,
                    sender,
                    receiver,
                    events,
                    _router: router,
                }
            }

            let (topic, other_topic) = (own_topic(), own_topic());
            let started = Instant::now();
            let mut first = member(topic).await;
            let mut second = member(topic).await;
            let stranger = member(other_topic).await;
            let ids = (first.endpoint.id(), second.endpoint.id());
            let mut stderr = io::stderr();
            let mut seen_first = HashSet::new();
            let mut seen_second = HashSet::new();
            let mut neighbors = (false, false);

            let deadline = tokio_time::sleep(Duration::from_secs(30));
            tokio::pin!(deadline);
            while !(neighbors.0 && neighbors.1) {
                tokio::select! {
                    () = &mut deadline => break,
                    Some(event) = first.events.recv() => {
                        if let LanEvent::Seen(address) = event {
                            let _ = writeln!(stderr, "lan: first saw {} at {:?}", address.id.fmt_short(), started.elapsed());
                            seen_first.insert(address.id);
                            add_peer_addr(&first.book, address.clone());
                            first.sender.neighbor_peers(vec![address.id]).await.expect("graft request");
                        }
                    }
                    Some(event) = second.events.recv() => {
                        if let LanEvent::Seen(address) = event {
                            let _ = writeln!(stderr, "lan: second saw {} at {:?}", address.id.fmt_short(), started.elapsed());
                            seen_second.insert(address.id);
                            add_peer_addr(&second.book, address.clone());
                            second.sender.neighbor_peers(vec![address.id]).await.expect("graft request");
                        }
                    }
                    Some(Ok(Event::NeighborUp(id))) = first.receiver.next() => {
                        if id == ids.1 {
                            let _ = writeln!(stderr, "lan: first has the second as neighbor at {:?}", started.elapsed());
                            neighbors.0 = true;
                        }
                    }
                    Some(Ok(Event::NeighborUp(id))) = second.receiver.next() => {
                        if id == ids.0 {
                            let _ = writeln!(stderr, "lan: second has the first as neighbor at {:?}", started.elapsed());
                            neighbors.1 = true;
                        }
                    }
                }
            }

            assert!(
                neighbors.0 && neighbors.1,
                "the two members did not become gossip neighbors through the LAN within 30 s: first saw {seen_first:?}, second saw {seen_second:?}, neighbors {neighbors:?}"
            );
            assert!(
                !seen_first.contains(&stranger.endpoint.id())
                    && !seen_second.contains(&stranger.endpoint.id()),
                "a member of another mesh was reported"
            );
            first.endpoint.close().await;
            second.endpoint.close().await;
            stranger.endpoint.close().await;
        },
    );
}

/// A merge kept the address of every beacon that this process held under the rendezvous id.
#[test]
fn replacing_a_peer_address_leaves_exactly_the_new_one() {
    use super::{add_peer_addr, replace_peer_addr};

    let _guard = ::habilis_network_test_tracing::init();
    let book = AddressBook::default();
    let id = iroh::SecretKey::generate().public();
    let at = |port: u16| {
        iroh::EndpointAddr::new(id)
            .with_ip_addr(net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)))
    };
    add_peer_addr(&book, at(4000));

    replace_peer_addr(&book, at(5000));

    let entry = book.info_of(id).expect("an entry").into_endpoint_addr();
    let ip_addrs: Vec<_> = entry.ip_addrs().copied().collect();
    assert_eq!(
        ip_addrs,
        vec![net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, 5000))],
        "the book keeps the address of a beacon that is gone"
    );
}

#[test]
fn the_mesh_policy_turns_off_the_paths_it_leaves_out() {
    let _guard = ::habilis_network_test_tracing::init();
    let webrtc_only = TransportPolicy::default().udp(false);
    let on_webrtc = TransportOpts::default().within(&webrtc_only);
    assert!(
        !on_webrtc.udp && on_webrtc.webrtc && on_webrtc.relay,
        "the webrtc policy turns off the paths it leaves out"
    );

    let udp_only = TransportPolicy::default().webrtc(false);
    let on_udp = TransportOpts::default().within(&udp_only);
    assert!(
        on_udp.udp && !on_udp.webrtc && on_udp.relay,
        "the udp policy keeps udp and relay and turns off webrtc"
    );

    let narrow_node = TransportOpts::webrtc_only().within(&TransportPolicy::default());
    assert!(
        !narrow_node.udp && narrow_node.webrtc,
        "a mesh never turns on a path the node lacks"
    );
}

// Binds the `Minimal`-based reachable branch (the default relay
// ladder, no lookup wired) and the loopback all-off branch. mDNS
// multicast / mainline-DHT socket setup is environment-dependent, so
// it is not exercised here; presence-allowlist resolution is
// unit-tested in `protocol::meshes`, and the relay list logic in
// [`super::relay`].

/// **A receiver that never reads grants the whole window to one stream.** Every endpoint of the
/// engine sets the QUIC windows of decision D11: 16 `MiB` for a stream and for a connection, far
/// above the iroh default of about 1.2 `MiB`, so that one blob stream can use the whole window, and
/// still a bound for a peer that sends faster than the node reads. The test pins the value, so
/// that a change of the constant is a change of the test.
///
/// The sender is a plain iroh endpoint whose own buffer is capped at 64 `KiB`. It cannot get
/// more than that ahead of what the receiver has taken in, so the bytes that its writes
/// accept, less its own buffer, are what the receiver granted. Nobody reads at the receiver.
#[cfg(feature = "host")]
#[test]
fn a_receiver_that_never_reads_grants_the_whole_window_to_one_stream() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            use std::sync::Arc;
            use std::sync::atomic::{AtomicUsize, Ordering};
            use std::time::Duration;

            const ALPN: &[u8] = b"habilis-test/flood/0";
            const WINDOW: usize = 16 * 1024 * 1024;
            const SENDER_BUFFER: usize = 64 * 1024;
            let receiver = super::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                vec![ALPN.to_vec()],
                super::TransportHandles::default(),
            )
            .await
            .expect("bind the receiver");
            let transport = endpoint::QuicTransportConfig::builder()
                .send_window(SENDER_BUFFER as u64)
                .build();
            let sender: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .transport_config(transport)
                .bind()
                .await
                .expect("bind the sender");

            let receiving = tokio::spawn({
                let receiver = receiver.clone();
                async move {
                    let incoming = receiver.accept().await.expect("an incoming connection");
                    let connection = incoming.await.expect("the handshake");
                    let stream = connection.accept_uni().await.expect("a stream");
                    // Nothing is read: the connection and the stream stay open and unread.
                    tokio_time::sleep(Duration::from_secs(10)).await;
                    drop((connection, stream));
                }
            });
            let connection = sender
                .connect(receiver.addr(), ALPN)
                .await
                .expect("connect to the receiver");
            let mut stream = connection.open_uni().await.expect("open a stream");
            // the writers and the test share the accepted count
            let accepted = Arc::new(AtomicUsize::new(0));
            let writing = tokio::spawn({
                let accepted = Arc::clone(&accepted);
                async move {
                    let chunk = vec![0u8; 16 * 1024];
                    while stream.write_all(&chunk).await.is_ok() {
                        accepted.fetch_add(chunk.len(), Ordering::Relaxed);
                    }
                }
            });

            tokio_time::sleep(Duration::from_secs(2)).await;
            let taken_in = accepted
                .load(Ordering::Relaxed)
                .saturating_sub(SENDER_BUFFER);
            writing.abort();
            receiving.abort();

            assert!(
                taken_in > WINDOW - 4 * 1024 * 1024 && taken_in <= WINDOW + 64 * 1024,
                "the receiver took in {taken_in} bytes of a stream nobody read; the window is {WINDOW}"
            );
            sender.close().await;
            receiver.close().await;
        },
    );
}

/// **Many streams that nobody reads still fit in the connection window.** Forty streams
/// at 16 `MiB` each could hold 640 `MiB`; the window of the connection (decision D11) holds the
/// receiver to 16 `MiB` for all of them together, where the iroh defaults let it take in about
/// 47 `MiB`. The test pins the value, and also that the receiver does take in the window. Counted
/// at the sender, as in
/// `a_receiver_that_never_reads_grants_the_whole_window_to_one_stream`.
#[cfg(feature = "host")]
#[test]
fn streams_that_nobody_reads_fit_in_the_connection_window() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            use std::sync::Arc;
            use std::sync::atomic::{AtomicUsize, Ordering};
            use std::time::Duration;

            const ALPN: &[u8] = b"habilis-test/flood/1";
            const WINDOW: usize = 16 * 1024 * 1024;
            const SENDER_BUFFER: usize = 64 * 1024;
            const STREAMS: usize = 40;
            let receiver = super::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                vec![ALPN.to_vec()],
                super::TransportHandles::default(),
            )
            .await
            .expect("bind the receiver");
            let transport = endpoint::QuicTransportConfig::builder()
                .send_window(SENDER_BUFFER as u64)
                .build();
            let sender: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .transport_config(transport)
                .bind()
                .await
                .expect("bind the sender");

            let receiving = tokio::spawn({
                let receiver = receiver.clone();
                async move {
                    let incoming = receiver.accept().await.expect("an incoming connection");
                    let connection = incoming.await.expect("the handshake");
                    let mut streams = Vec::new();
                    while let Ok(stream) = connection.accept_uni().await {
                        streams.push(stream);
                    }
                }
            });
            let connection = sender
                .connect(receiver.addr(), ALPN)
                .await
                .expect("connect to the receiver");
            // the writers and the test share the accepted count
            let accepted = Arc::new(AtomicUsize::new(0));
            let mut writers = Vec::new();
            for _ in 0..STREAMS {
                let mut stream = connection.open_uni().await.expect("open a stream");
                let accepted = Arc::clone(&accepted);
                writers.push(tokio::spawn(async move {
                    let chunk = vec![0u8; 16 * 1024];
                    while stream.write_all(&chunk).await.is_ok() {
                        accepted.fetch_add(chunk.len(), Ordering::Relaxed);
                    }
                }));
            }

            tokio_time::sleep(Duration::from_secs(6)).await;
            let taken_in = accepted
                .load(Ordering::Relaxed)
                .saturating_sub(SENDER_BUFFER);
            for writer in writers {
                writer.abort();
            }
            receiving.abort();

            assert!(
                taken_in > WINDOW - 4 * 1024 * 1024 && taken_in <= WINDOW + 64 * 1024,
                "the receiver took in {taken_in} bytes of {STREAMS} streams nobody read; the connection window is {WINDOW}"
            );
            sender.close().await;
            receiver.close().await;
        },
    );
}

// An address that changes is told again, so addresses are registered again and again for one
// endpoint. The endpoint has one lookup service for them, made once by `address_book`, not one
// per registration.
#[test]
fn the_addresses_of_one_endpoint_go_to_one_lookup_service() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let peer = iroh::SecretKey::generate().public();
        let at =
            |ip: &str| iroh::EndpointAddr::new(peer).with_ip_addr(ip.parse().expect("an address"));
        let first = build_peer_endpoint(&LookupOpts::loopback())
            .await
            .expect("loopback endpoint must bind");
        let second = build_peer_endpoint(&LookupOpts::loopback())
            .await
            .expect("loopback endpoint must bind");
        let services =
            |endpoint: &iroh::Endpoint| endpoint.address_lookup().expect("lookup services").len();
        let (first_before, second_before) = (services(&first), services(&second));

        let first_book = super::address_book(&first);
        super::add_peer_addr(&first_book, at("192.0.2.1:4000"));
        super::add_peer_addr(&first_book, at("192.0.2.2:4000"));
        let second_book = super::address_book(&second);
        super::add_peer_addr(&second_book, at("192.0.2.3:4000"));

        assert_eq!(
            services(&first),
            first_before + 1,
            "two registrations for one endpoint add one lookup service"
        );
        assert_eq!(
            services(&second),
            second_before + 1,
            "another endpoint has a book of its own"
        );
        first.close().await;
        second.close().await;
    });
}

#[test]
fn loopback_all_off_binds() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let endpoint = build_peer_endpoint(&LookupOpts::loopback())
            .await
            .expect("loopback endpoint must bind");
        endpoint.close().await;
    });
}

// The underlay gets a `WebRTC` leg only when it is asked for, and only when
// this instance has `WebRTC` on. Its table takes the cap it is given (G).
// A browser adds the browser floor to the cost of its links; every other number is the engine's.
#[cfg(feature = "multihop")]
#[test]
fn the_handle_config_of_a_browser_differs_from_the_engine_s_in_the_link_cost_only() {
    let _guard = ::habilis_network_test_tracing::init();
    let native = super::multihop_handle_config(PayloadPath::RelayAllowed);
    let browser = super::peer::browser_handle_config(PayloadPath::RelayAllowed);
    assert_eq!(
        native.link_cost,
        habilis_network_iroh_multihop_transport::NATIVE_LINK_FLOOR,
        "the native link floor is the engine's"
    );
    assert_eq!(
        browser.link_cost,
        habilis_network_iroh_multihop_transport::BROWSER_LINK_FLOOR
            + habilis_network_iroh_multihop_transport::NATIVE_LINK_FLOOR,
        "the browser link floor differs from the engine's"
    );
    assert_eq!(
        browser.link_cost(native.link_cost),
        native,
        "apart from the link cost the browser config matches the engine"
    );
}

#[cfg(feature = "host")]
#[test]
fn the_underlay_leg_takes_the_cap_it_is_given_and_needs_webrtc_on() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let build = |options: TransportOpts, cap: Option<usize>| async move {
            super::build_peer_multihop_with(
                &LookupOpts::loopback(),
                options,
                None,
                super::multihop_handle_config(PayloadPath::DirectOnly),
                cap,
                None,
                super::HomePolicy::default(),
            )
            .await
            .expect("a multihop peer binds")
        };

        let (endpoint, handle, _webrtc, leg) = build(TransportOpts::default(), Some(5)).await;
        let leg = leg.expect("a leg when a cap is given");
        assert_eq!(leg.admission.cap(), 5, "the table has the cap of G");
        assert_eq!(
            leg.endpoint.id(),
            handle.underlay_id().get(),
            "the leg is on the underlay"
        );
        assert_eq!(
            leg.handle.session_count(),
            0,
            "the underlay leg starts with no sessions"
        );
        handle.close().await;
        endpoint.close().await;

        let (capless_endpoint, capless_handle, _, without_cap) =
            build(TransportOpts::default(), None).await;
        capless_handle.close().await;
        capless_endpoint.close().await;
        assert!(without_cap.is_none(), "no cap, no leg");
        let off = TransportOpts {
            webrtc: false,
            ..TransportOpts::default()
        };
        let (off_endpoint, off_handle, _, webrtc_off) = build(off, Some(5)).await;
        off_handle.close().await;
        off_endpoint.close().await;
        assert!(webrtc_off.is_none(), "WebRTC off, no leg");
    });
}

// A test can switch the leg of the underlay off for the whole process, which
// is the control cell of a measurement.
#[cfg(all(feature = "host", feature = "iroh-test-utils"))]
#[test]
fn a_test_can_switch_the_underlay_leg_off() {
    let _guard = ::habilis_network_test_tracing::init();
    assert_eq!(super::underlay_cap(7), Some(7), "on by default");
    super::set_underlay_leg_off(true);
    assert_eq!(super::underlay_cap(7), None, "switched off");
    super::set_underlay_leg_off(false);
    assert_eq!(super::underlay_cap(7), Some(7), "switched on again");
}

// One identity per peer: the application endpoint (UDP and relay), the
// WebRTC address and the multihop hop identity share one key. The underlay
// has a key of its own (see `build_peer_multihop`).
#[cfg(feature = "host")]
#[test]
fn one_key_serves_udp_webrtc_and_multihop() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (endpoint, handle, webrtc) = super::build_peer_multihop(
            &LookupOpts::loopback(),
            TransportOpts::default(),
            None,
            PayloadPath::DirectOnly,
        )
        .await
        .expect("a multihop peer binds");
        assert_eq!(handle.app_id().get(), endpoint.id(), "hop identity");
        assert_eq!(
            webrtc.transport().local_id(),
            endpoint.id(),
            "WebRTC address"
        );
        assert_ne!(
            handle.underlay_addr().id,
            endpoint.id(),
            "a relay hands an id's packets to one endpoint only"
        );
        handle.close().await;
        endpoint.close().await;
    });
}

// An injected endpoint's multihop handle must obey the mesh's relay rule. Its
// keys are checked when it is bound: see `InjectedEndpoint::bind`.
#[test]
fn an_injected_multihop_handle_must_obey_the_mesh_relay_rule() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let lookups = LookupOpts::loopback();
        let (endpoint, _webrtc) = super::build_peer_webrtc(&lookups, TransportOpts::default())
            .await
            .expect("a peer binds");
        super::check_injected_against_mesh(&endpoint, false, &lookups, false, false)
            .expect("a handle that does not carry cells is allowed");
        let relay_error =
            super::check_injected_against_mesh(&endpoint, true, &lookups, false, false)
                .expect_err("relay cells on a lookup-only mesh");
        assert!(relay_error.to_string().contains("relay"), "{relay_error}");
        super::check_injected_against_mesh(&endpoint, true, &lookups, true, false)
            .expect("the mesh lets the relay carry cells");
        endpoint.close().await;
    });
}

/// The window of a starting holder: the rung is bound with an empty ALPN list and its router
/// has not set `GOSSIP_ALPN` yet (`build_endpoint` gives a rung exactly this before
/// `Router::spawn`). A dial on `GOSSIP_ALPN` then fails on the ALPN, which a listener sends
/// before any certificate: it proves nothing about the identity, so the probe must not
/// answer `Foreign`, which makes a walk bind a second rung.
/// **The endpoint of a loopback mesh listens on loopback sockets only, the `IPv6` ones included.** A
/// bind address replaces the default of its own family and no other, so the default `[::]`, which
/// listens on every interface, stayed beside the loopback `127.0.0.1` that the branch bound: the mesh
/// that promises "zero external network calls" could be reached from the network over `IPv6`.
#[test]
#[cfg(feature = "host")]
fn the_endpoint_of_a_loopback_mesh_listens_on_loopback_sockets_only() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{TransportHandles, build_endpoint};

        let endpoint = build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            TransportHandles::default(),
        )
        .await
        .expect("an endpoint");
        let sockets = endpoint.bound_sockets();
        endpoint.close().await;

        assert!(
            sockets.iter().all(|socket| socket.ip().is_loopback()),
            "the endpoint of a loopback mesh listens beyond it: {sockets:?}"
        );
    });
}

/// **The application endpoint of a node that asks for a loopback bind listens on this host only,
/// whatever its mesh looks up.** A member of a test that runs on one machine must not listen on
/// every interface of it because its mesh names a relay: a host on the network could then send a
/// handshake to a test member. The other sockets of the node have a test each: the underlay, the
/// rendezvous endpoint, and the session of a `WebRTC` link.
#[test]
#[cfg(all(feature = "host", feature = "iroh-test-utils"))]
fn the_application_endpoint_of_a_node_that_asks_for_a_loopback_bind_listens_on_this_host_only() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{TransportHandles, build_endpoint, test_relay};
        use crate::lookup::{Bind, TransportOpts};

        let (relay_url, _relay) = test_relay::spawn_plain().await.expect("a local relay");
        let lookups = LookupOpts::new(RelayChoice::Custom(vec![relay_url]));
        let handles = TransportHandles {
            options: TransportOpts::default().bind(Bind::Loopback),
            ..TransportHandles::default()
        };
        let endpoint = build_endpoint(&lookups, None, None, Vec::new(), handles)
            .await
            .expect("an endpoint");
        let sockets = endpoint.bound_sockets();
        endpoint.close().await;

        assert!(
            sockets.iter().all(|socket| socket.ip().is_loopback()),
            "the endpoint of a mesh with a relay on this host listens beyond it: {sockets:?}"
        );
    });
}

/// **An address of a member names only a relay of the mesh.** A node with no IP socket, as a browser
/// is, reaches a member over a rung of a custom list. A relay that the list does not hold gets
/// no request.
#[test]
#[cfg(all(feature = "host", feature = "iroh-test-utils"))]
fn an_address_names_only_a_relay_of_the_mesh() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use super::{TransportHandles, build_endpoint, test_relay};

        const ALPN: &[u8] = b"habilis-network/test-named-relay";
        let (rung, _relay) = test_relay::spawn_plain().await.expect("a local relay");
        let other = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a listener");
        other.set_nonblocking(true).expect("a listener to poll");
        let named = format!("http://{}/", other.local_addr().expect("its address"));
        let named: iroh::RelayUrl = named.parse().expect("the URL of the listener");
        let lookups = LookupOpts::new(RelayChoice::Custom(vec![rung.clone()]));
        let options = TransportOpts {
            udp: false,
            ..TransportOpts::default()
        };
        let bind = async || {
            let handles = TransportHandles {
                options,
                ..TransportHandles::default()
            };
            let endpoint = build_endpoint(&lookups, None, None, vec![ALPN.to_vec()], handles);
            let endpoint = endpoint.await.expect("an endpoint");
            endpoint.online().await;
            endpoint
        };
        let (member, node) = (bind().await, bind().await);
        let accepting = member.clone();
        let accept = task::spawn(async move { accepting.accept().await?.await.ok() });

        let address = iroh::EndpointAddr::new(member.id())
            .with_relay_url(rung)
            .with_relay_url(named);
        let dial = node.connect(address, ALPN);
        let dialed = time::timeout(std_Duration::from_secs(10), dial).await;
        let refused = node.metrics().socket.remote_relays_refused.get();
        // The dial of a relay starts with the connection, so a request is there by now.
        time::sleep(std_Duration::from_secs(1)).await;
        let request = other.accept();

        node.close().await;
        member.close().await;
        accept.abort();
        assert!(
            matches!(dialed, Ok(Ok(_))),
            "no connection over a rung of the list: {dialed:?}"
        );
        assert!(refused > 0, "no relay was refused");
        assert!(
            request.is_err(),
            "a relay that is not in the list got a request"
        );
    });
}

/// **The endpoints that a node builds beside its own take its bind and no other option.** The
/// rendezvous endpoint and the prober of a beacon have no transport choice of their own, so a node
/// with `udp` off must not hand that choice to them.
#[test]
#[cfg(all(feature = "host", feature = "iroh-test-utils"))]
fn a_side_endpoint_takes_the_bind_of_the_node_and_no_other_option() {
    use crate::lookup::Bind;

    let node = TransportOpts {
        udp: false,
        ..TransportOpts::default()
    }
    .bind(Bind::Loopback);

    let side = super::bind_only(node);

    assert_eq!(side.bind, Bind::Loopback, "the bind of the node");
    assert!(
        side.udp,
        "the udp choice of the node stays with its member endpoint"
    );
}

/// **A node stays on this host when its mesh is loopback or when it binds loopback.** One answer
/// for 2 things: the `WebRTC` sessions of the node gather host candidates only, and bind their
/// sockets on loopback.
#[test]
#[cfg(all(feature = "host", feature = "iroh-test-utils"))]
fn a_node_stays_on_this_host_when_its_mesh_or_its_bind_says_so() {
    use crate::lookup::Bind;

    let all_interfaces = TransportOpts::default();
    let loopback = TransportOpts::default().bind(Bind::Loopback);
    assert!(
        super::stays_on_this_host(true, all_interfaces),
        "a loopback mesh"
    );
    assert!(
        super::stays_on_this_host(false, loopback),
        "a loopback bind"
    );
    assert!(super::stays_on_this_host(true, loopback), "both");
    assert!(!super::stays_on_this_host(false, all_interfaces), "neither");
}

/// **The underlay of a node that binds loopback binds loopback too.** A node has 2 endpoints, the
/// application endpoint and its underlay, and the second one took no bind: it listened on every
/// interface of the host, and so did the sockets that a subnet bind added to it.
#[test]
#[cfg(all(feature = "multihop", feature = "iroh-test-utils"))]
fn the_underlay_of_a_node_that_binds_loopback_binds_loopback_too() {
    use super::peer;
    use crate::lookup::Bind;

    let node = TransportOpts::default().bind(Bind::Loopback);
    assert_eq!(
        peer::underlay_options(node).bind,
        Bind::Loopback,
        "the underlay of a loopback node listens beyond the host"
    );
    let without_udp = TransportOpts {
        udp: false,
        ..TransportOpts::default()
    };
    assert!(
        !peer::underlay_options(without_udp).udp,
        "the underlay keeps the udp of the node"
    );
}

/// A listener that serves no protocol of the dial is another service, also on the identity that was
/// asked for: the router of a rendezvous sets its protocols before its first accept.
#[test]
fn a_listener_that_serves_no_protocol_is_not_a_rendezvous() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use std::net::SocketAddr;

        use iroh::{EndpointAddr, SecretKey};

        use super::{ProbeAnswer, TransportHandles, build_endpoint, probe_answer};

        let secret = SecretKey::generate();
        let id = secret.public();
        let port = testing::free_rung_port();
        let holder = build_endpoint(
            &LookupOpts::loopback(),
            Some(secret),
            Some(port),
            Vec::new(),
            TransportHandles::default(),
        )
        .await
        .expect("a bound rung without a router");
        let driving = holder.clone();
        let task = task::spawn(async move {
            while let Some(incoming) = driving.accept().await {
                if let Ok(accepting) = incoming.accept() {
                    let _ = accepting.await;
                }
            }
        });
        let prober = build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            TransportHandles::default(),
        )
        .await
        .expect("a prober");
        let address =
            EndpointAddr::new(id).with_ip_addr(SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)));

        let answer = probe_answer(&prober, address, std_Duration::from_secs(2)).await;

        prober.close().await;
        holder.close().await;
        task.abort();
        assert_eq!(
            answer,
            ProbeAnswer::Foreign,
            "no rendezvous refuses the protocol of the dial"
        );
    });
}

/// A listener of the identity that was asked for, which refuses every connection (a beacon that
/// is saturated or going down does the same), is not another mesh: its refusal proves nothing
/// about the identity, so the probe must not answer `Foreign`, which makes a walk bind a rung.
#[test]
fn a_refusal_from_a_listener_of_our_identity_is_not_a_foreign_mesh() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use std::net::SocketAddr;

        use iroh::{EndpointAddr, SecretKey};
        use iroh_gossip::net::GOSSIP_ALPN;

        use super::{ProbeAnswer, TransportHandles, build_endpoint, probe_answer};

        let secret = SecretKey::generate();
        let id = secret.public();
        let port = testing::free_rung_port();
        let listener = build_endpoint(
            &LookupOpts::loopback(),
            Some(secret),
            Some(port),
            vec![GOSSIP_ALPN.to_vec()],
            TransportHandles::default(),
        )
        .await
        .expect("a listener of our identity");
        let refusing = listener.clone();
        let task = task::spawn(async move {
            while let Some(incoming) = refusing.accept().await {
                incoming.refuse();
            }
        });
        let prober = build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            TransportHandles::default(),
        )
        .await
        .expect("a prober");
        let address =
            EndpointAddr::new(id).with_ip_addr(SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)));

        let answer = probe_answer(&prober, address, std_Duration::from_secs(2)).await;

        prober.close().await;
        listener.close().await;
        task.abort();
        assert_ne!(
            answer,
            ProbeAnswer::Foreign,
            "a listener that refused is not another mesh: it proved no identity"
        );
        assert_ne!(answer, ProbeAnswer::Ours, "a refused dial did not open");
    });
}

/// The router of a peer serves each protocol that another peer dials. A dial with a protocol that the router does not
/// serve fails in the handshake, and a member that sends takes the relay or tries again: nothing else tells that a
/// protocol is gone. The chunk protocol is added by the caller of `build_mesh`, and `chunked_state_loopback` covers it.
#[test]
fn the_router_of_a_peer_serves_each_protocol_that_a_peer_dials() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};
        use iroh_gossip::net::GOSSIP_ALPN;

        use super::{TransportHandles, build_endpoint, build_mesh};
        use crate::transport::{self, IceProfile, SignalAdmission, UnicastAcceptor};

        let bind = |protocols: Vec<Vec<u8>>| async {
            let handles = TransportHandles::default();
            build_endpoint(&LookupOpts::loopback(), None, None, protocols, handles)
                .await
                .expect("a loopback endpoint")
        };
        let node = bind(vec![GOSSIP_ALPN.to_vec()]).await;
        let address = node.addr();
        let handle = WebRtcHandle::new(WebRtcTransport::new(node.id()));
        let (frames_tx, _frames) = mpsc::channel(1);
        let (_gossip, router, _book) = build_mesh(
            node,
            5,
            Some(UnicastAcceptor::for_test(
                frames_tx,
                PayloadPath::RelayAllowed,
            )),
            Some((
                handle,
                SignalAdmission::new(4),
                IceProfile { host_only: true },
            )),
            PathGate::SelectedOnly,
            habilis_network_iroh_transport_util::ProtocolSet::default(),
            GatePolicy {
                relay_transport: true,
                needs_session: false,
            },
        );
        let dialer = bind(Vec::new()).await;

        let mut refused = Vec::new();
        for protocol in [
            GOSSIP_ALPN,
            webrtc::NUDGE_ALPN,
            transport::UNICAST_ALPN,
            transport::MESH_WEBRTC_SIGNAL_ALPN,
        ] {
            if let Err(error) = dialer.connect(address.clone(), protocol).await {
                refused.push((String::from_utf8_lossy(protocol), error.to_string()));
            }
        }

        dialer.close().await;
        let _ = router.shutdown().await;
        assert!(refused.is_empty(), "protocols not served: {refused:?}");
    });
}

/// The address of a peer has one source, its signed `PeerInfo`. The peer here sends none, so a member that hears of it in a
/// membership message has no address to dial.
#[test]
fn the_address_of_a_peer_has_one_source() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use iroh::protocol::Router;
        use iroh_gossip::net::{GOSSIP_ALPN, Gossip};
        use iroh_gossip::proto::TopicId;

        use super::{TransportHandles, add_peer_addr, address_book, build_endpoint, build_mesh};

        let bind = || async {
            let protocols = vec![GOSSIP_ALPN.to_vec()];
            let handles = TransportHandles::default();
            build_endpoint(&LookupOpts::loopback(), None, None, protocols, handles)
                .await
                .expect("a loopback endpoint")
        };
        let member = |endpoint| {
            let protocols = habilis_network_iroh_transport_util::ProtocolSet::default();
            let policy = GatePolicy {
                relay_transport: true,
                needs_session: false,
            };
            let gate = PathGate::SelectedOnly;
            build_mesh(endpoint, 5, None, None, gate, protocols, policy)
        };
        let topic = TopicId::from_bytes([7; 32]);

        let (first, second, peer) = (bind().await, bind().await, bind().await);
        let (first_gossip, first_router, _first_book) = member(first.clone());
        let (second_gossip, second_router, second_book) = member(second.clone());
        add_peer_addr(&second_book, first.addr());
        let _first_topic = first_gossip
            .subscribe(topic, Vec::new())
            .await
            .expect("the first member opens the topic");
        let mut second_topic = second_gossip
            .subscribe(topic, vec![first.id()])
            .await
            .expect("the second member opens the topic");
        second_topic.joined().await.expect("the members link");

        // The gossip of the library, with its defaults: this peer is no member of the engine.
        add_peer_addr(&address_book(&peer), second.addr());
        let peer_gossip = Gossip::builder().spawn(peer.clone());
        let peer_router: Router = Router::builder(peer.clone())
            .accept(GOSSIP_ALPN, peer_gossip.clone())
            .spawn();
        let mut peer_topic = peer_gossip
            .subscribe(topic, vec![second.id()])
            .await
            .expect("the peer opens the topic");
        peer_topic.joined().await.expect("the peer links");

        // The second member tells the first one of the peer, and the first one dials it.
        let dials = first_gossip.metrics();
        let connected = || dials.actor_tick_dialer_success.get();
        let failed = || dials.actor_tick_dialer_failure.get();
        let dialed = time::timeout(std_Duration::from_secs(10), async {
            while connected() + failed() == 0 {
                time::sleep(std_Duration::from_millis(10)).await;
            }
        })
        .await;
        let connected = connected();

        let _ = peer_router.shutdown().await;
        let _ = first_router.shutdown().await;
        let _ = second_router.shutdown().await;
        assert!(dialed.is_ok(), "the first member never dialed the peer");
        assert_eq!(
            connected, 0,
            "a member dials only an address that a `PeerInfo` gave"
        );
    });
}

/// A process that is not a node of the test can dial a port of the test. An example is a member of another mesh of the
/// host, which looks for its rendezvous at a port that the holder left. The router of the node logs a WARN for that dial,
/// and the guard of the test does not count it.
#[test]
fn a_dial_of_a_stranger_with_an_unknown_protocol_fails_no_test() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use iroh::protocol::Router;

        use super::{TransportHandles, build_endpoint};

        let bind = || async {
            let handles = TransportHandles::default();
            build_endpoint(&LookupOpts::loopback(), None, None, Vec::new(), handles)
                .await
                .expect("a loopback endpoint")
        };
        let node = bind().await;
        let router = Router::builder(node.clone())
            .accept(webrtc::NUDGE_ALPN, webrtc::NudgeAcceptor)
            .spawn();
        let stranger = bind().await;

        let dialed = stranger.connect(node.addr(), b"stranger/1").await;

        assert!(dialed.is_err(), "the node serves no protocol of a stranger");
        let logged = time::timeout(std_Duration::from_secs(5), async {
            while !::habilis_network_test_tracing::saw_warn("iroh::protocol", "error 120") {
                time::sleep(std_Duration::from_millis(10)).await;
            }
        })
        .await;
        stranger.close().await;
        let _ = router.shutdown().await;
        assert!(logged.is_ok(), "the router did not log the dial");
    });
}

/// A session that attaches to the rendezvous is followed by a nudge: a dial on the nudge ALPN
/// that does its work only when it completes. The router of the beacon is built with no
/// unicast acceptor, so it has to serve the nudge ALPN all the same, or the handshake fails
/// with `no_application_protocol` and the nudge does nothing.
#[test]
fn a_router_that_carries_no_unicast_completes_a_nudge() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        use std::net::SocketAddr;

        use iroh::{EndpointAddr, SecretKey};
        use iroh_gossip::net::GOSSIP_ALPN;

        use super::{TransportHandles, build_endpoint, build_mesh};

        let secret = SecretKey::generate();
        let id = secret.public();
        let port = testing::free_rung_port();
        let beacon = build_endpoint(
            &LookupOpts::loopback(),
            Some(secret),
            Some(port),
            vec![GOSSIP_ALPN.to_vec()],
            TransportHandles::default(),
        )
        .await
        .expect("a beacon endpoint");
        let (_gossip, router, _book) = build_mesh(
            beacon,
            5,
            None,
            None,
            PathGate::SelectedOnly,
            habilis_network_iroh_transport_util::ProtocolSet::default(),
            GatePolicy {
                relay_transport: true,
                needs_session: false,
            },
        );
        let dialer = build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            TransportHandles::default(),
        )
        .await
        .expect("a dialer");
        let address =
            EndpointAddr::new(id).with_ip_addr(SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)));

        let nudge = time::timeout(
            std_Duration::from_secs(5),
            dialer.connect(address, webrtc::NUDGE_ALPN),
        )
        .await
        .map(|dialed| dialed.map(|_| ()));

        dialer.close().await;
        let _ = router.shutdown().await;
        assert!(
            matches!(nudge, Ok(Ok(()))),
            "the nudge did not complete: {nudge:?}"
        );
    });
}

/// What each way a dial can end proves: the verdict of our verifier on the key, and the close of a
/// listener without our protocol, are another service. Another close, a reset, a version mismatch
/// and an alert of our own that is not about the key say nothing of the identity; a local failure
/// says nothing.
#[test]
fn every_way_a_dial_ends_is_read_by_what_it_proves() {
    use iroh::endpoint::{ConnectionError, TransportError, TransportErrorCode};

    use super::probe_answer::{ProbeAnswer, answer_of_connection_error};

    let _guard = ::habilis_network_test_tracing::init();
    let alert = |code: u8| {
        ConnectionError::TransportError(TransportError::new(
            TransportErrorCode::crypto(code),
            String::new(),
        ))
    };
    let unknown_ca = alert(48);
    let no_application_protocol = alert(120);
    let handshake_failure = alert(40);
    assert_eq!(
        answer_of_connection_error(&unknown_ca),
        ProbeAnswer::Foreign,
        "the verifier rejected the key"
    );
    let listener_without_our_protocol = ConnectionError::ConnectionClosed(
        TransportError::new(TransportErrorCode::crypto(120), String::new()).into(),
    );
    assert_eq!(
        answer_of_connection_error(&listener_without_our_protocol),
        ProbeAnswer::Foreign,
        "no rendezvous sends this, so this listener is not one"
    );
    for refused in [
        no_application_protocol,
        handshake_failure,
        ConnectionError::Reset,
        ConnectionError::VersionMismatch,
    ] {
        assert_eq!(
            answer_of_connection_error(&refused),
            ProbeAnswer::Refused,
            "{refused:?}"
        );
    }
    for silent in [
        ConnectionError::TimedOut,
        ConnectionError::LocallyClosed,
        ConnectionError::CidsExhausted,
    ] {
        assert_eq!(
            answer_of_connection_error(&silent),
            ProbeAnswer::NoAnswer,
            "{silent:?}"
        );
    }
}

#[test]
#[ignore = "needs the public relay list; run with --ignored"]
fn public_default_relay_binds() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        // No lookup wired: exercises the `Minimal` + pinned-list
        // composition. `bind()` is non-blocking wrt the relay, so this
        // is offline-safe even with the relay list configured.
        let endpoint = build_peer_endpoint(&LookupOpts::public_preset())
            .await
            .expect("endpoint with pinned relay list must bind");
        endpoint.close().await;
    });
}
