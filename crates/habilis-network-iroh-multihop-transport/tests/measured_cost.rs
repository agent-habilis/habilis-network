//! A measured link cost moves a route off a slow relay that a fixed cost keeps it on.
//!
//! Alice reaches bob through one of two relays. The relay with the lower app id sits behind a
//! UDP proxy that delays each datagram by `DELAY` each way, so the link from alice to it has a
//! round trip of about twice `DELAY`. With a fixed cost for every link the two routes tie, and the
//! tie goes to the lowest app id: the slow relay. With measured costs alice's writer reads the
//! round trip of the slow link, its cost rises past the unknown cost of the fast link, and the
//! next vector moves the route to the fast relay.
//!
//! The test runs the same mesh in both modes. It echoes over a real QUIC connection between alice
//! and bob that rides the multihop transport alone, and prints the first hop and the median round
//! trip of the last echoes on a `MEASURE` line. The link-state tick runs every `TICK`, a shorter
//! stand-in for the 15 s of the engine.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use habilis_network_iroh_multihop_transport::{
    AppId, CostRefresh, HandleConfig, LinkVector, MultihopHandle, underlay_secret,
};
use habilis_network_util::js_number::JsUint;
use iroh::endpoint::{Connection, presets};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey};
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::{io, task, time};

const ECHO_ALPN: &[u8] = b"multihop-test/measured-cost/1";
/// The delay that the proxy adds to each datagram, each way.
const DELAY: Duration = Duration::from_millis(75);
/// The link-state tick of the test.
const TICK: Duration = Duration::from_secs(2);
/// How long each mode echoes.
const RUN: Duration = Duration::from_secs(12);
/// How long one echo may take: far more than the slow route's round trip.
const ECHO_DEADLINE: Duration = Duration::from_secs(10);
/// When the steady part of the run starts: the echoes after it give the steady round trip.
const STEADY_FROM: Duration = RUN.saturating_sub(Duration::from_secs(4));
/// The fixed cost of every link in the fixed mode: the floor of a native node and the unknown part,
/// the cost a link has before it is measured.
const FIXED: u32 = 105;

#[derive(Debug, Clone, Copy)]
struct Echo;

impl ProtocolHandler for Echo {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        loop {
            let Ok((mut send, mut recv)) = connection.accept_bi().await else {
                return Ok(());
            };
            io::copy(&mut recv, &mut send).await?;
            send.finish()?;
        }
    }
}

/// How alice costs her links.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Every link costs the same, as before the links were measured.
    Fixed,
    /// Each link costs what alice's writer measured on it.
    Measured,
}

/// The loopback addresses an underlay binds: alice has `V4` only and the slow relay `V6` only, so
/// alice reaches the slow relay through the proxy alone, which takes `V4` in front and sends `V6`
/// behind. The fast relay and bob have both, so every other pair has a direct path.
#[derive(Debug, Clone, Copy)]
enum Family {
    V4,
    V6,
    Both,
}

async fn underlay_endpoint(peer: &SecretKey, family: Family) -> Endpoint {
    let v4: SocketAddr = "127.0.0.1:0".parse().expect("loopback addr");
    let v6: SocketAddr = "[::1]:0".parse().expect("loopback addr");
    let builder = Endpoint::builder(presets::Minimal).secret_key(underlay_secret(peer));
    let mut builder = builder
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports();
    if matches!(family, Family::V4 | Family::Both) {
        builder = builder.bind_addr(v4).expect("valid bind addr");
    }
    if matches!(family, Family::V6 | Family::Both) {
        builder = builder.bind_addr(v6).expect("valid bind addr");
    }
    builder.bind().await.expect("bind underlay endpoint")
}

struct Node {
    app: Endpoint,
    handle: MultihopHandle,
    id: EndpointId,
}

async fn make_node(secret: &SecretKey, family: Family) -> Node {
    let underlay = underlay_endpoint(secret, family).await;
    let handle = MultihopHandle::new(secret, underlay, HandleConfig::default())
        .expect("underlay on the derived key");
    let builder = Endpoint::builder(presets::Minimal)
        .secret_key(secret.clone())
        .relay_mode(RelayMode::Disabled);
    let preset = builder.preset(handle.clone());
    let configured = preset.clear_ip_transports().clear_relay_transports();
    let app: Endpoint = configured.bind().await.expect("bind app endpoint");
    Node {
        app,
        handle,
        id: secret.public(),
    }
}

async fn make_relay(secret: &SecretKey, family: Family) -> MultihopHandle {
    let underlay = underlay_endpoint(secret, family).await;
    MultihopHandle::new(secret, underlay, HandleConfig::default())
        .expect("underlay on the derived key")
}

/// A UDP proxy in front of `target` that delays each datagram by `DELAY` each way. Datagrams to its
/// address go to `target`, and the answers go back to the last sender.
async fn delay_proxy(target: SocketAddr) -> SocketAddr {
    // the front socket is shared by the forward loop and the tasks that send answers back
    let front = Arc::new(
        UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("bind the front of the proxy"),
    );
    // the back socket is shared by the back loop and the tasks that send datagrams on
    let back = Arc::new(
        UdpSocket::bind("[::1]:0")
            .await
            .expect("bind the back of the proxy"),
    );
    back.connect(target).await.expect("connect the back");
    let address = front.local_addr().expect("the front address");
    // the last sender is written by the forward loop and read by the back loop
    let client: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    {
        let (front, back, client) = (Arc::clone(&front), Arc::clone(&back), Arc::clone(&client));
        task::spawn(async move {
            let mut buffer = vec![0u8; 65_536];
            while let Ok((len, from)) = front.recv_from(&mut buffer).await {
                *client.lock().await = Some(from);
                let datagram = buffer[..len].to_vec();
                let back = Arc::clone(&back);
                task::spawn(async move {
                    time::sleep(DELAY).await;
                    let _ = back.send(&datagram).await;
                });
            }
        });
    }
    task::spawn(async move {
        let mut buffer = vec![0u8; 65_536];
        while let Ok(len) = back.recv(&mut buffer).await {
            let Some(to) = *client.lock().await else {
                continue;
            };
            let datagram = buffer[..len].to_vec();
            let front = Arc::clone(&front);
            task::spawn(async move {
                time::sleep(DELAY).await;
                let _ = front.send_to(&datagram, to).await;
            });
        }
    });
    address
}

/// The vector of `handle`, as `secret` would sign it, with `underlay` in place of its address.
fn vector_at(
    secret: &SecretKey,
    underlay: EndpointAddr,
    links: &[(EndpointId, u32)],
) -> LinkVector {
    let since_epoch: Duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch");
    let seq = u64::try_from(since_epoch.as_millis()).expect("fits");
    LinkVector::signed(secret, JsUint::saturating(seq), underlay, app_links(links))
}

/// `links` with each end as an application id.
fn app_links(links: &[(EndpointId, u32)]) -> Vec<(AppId, u32)> {
    links
        .iter()
        .map(|(id, cost)| (AppId::new(*id), *cost))
        .collect()
}

/// The time of one echo over `connection`. An echo that takes longer than `ECHO_DEADLINE` fails
/// the test, so a stalled echo cannot hold the run past its end.
async fn echo_time(connection: &Connection) -> Duration {
    let started = Instant::now();
    let echo = async {
        let (mut send, mut recv) = connection.open_bi().await.expect("open bi stream");
        send.write_all(b"ping").await.expect("write");
        send.finish().expect("finish");
        recv.read_to_end(16).await.expect("read echo")
    };
    let echoed = time::timeout(ECHO_DEADLINE, echo)
        .await
        .expect("an echo stalled past its deadline");
    assert_eq!(echoed, b"ping", "echo mismatch over multihop");
    started.elapsed()
}

/// The first hop of alice toward bob at the end of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstHop {
    Slow,
    Fast,
    /// No route, or a hop that is neither relay: the run says nothing about the costs.
    Other,
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

/// One run of the mesh in `mode`: the first hop of alice at the end, and the median echo time of
/// the steady part.
async fn run(mode: Mode, seeds: [u8; 4]) -> (FirstHop, Duration) {
    let [alice_secret, first, second, bob_secret] =
        seeds.map(|seed| SecretKey::from_bytes(&[seed; 32]));
    // The slow relay is the one with the lower app id: a tie of costs goes to it.
    let (slow_secret, fast_secret) = if AppId::new(first.public()) < AppId::new(second.public()) {
        (first, second)
    } else {
        (second, first)
    };
    let alice = make_node(&alice_secret, Family::V4).await;
    let bob = make_node(&bob_secret, Family::Both).await;
    let slow = make_relay(&slow_secret, Family::V6).await;
    let fast = make_relay(&fast_secret, Family::Both).await;
    let (slow_id, fast_id) = (slow_secret.public(), fast_secret.public());

    let slow_underlay: EndpointAddr = slow.underlay_addr();
    let slow_address: SocketAddr = *slow_underlay
        .ip_addrs()
        .find(|address| address.is_ipv6())
        .expect("a V6 loopback address");
    let proxy = delay_proxy(slow_address).await;
    let slow_behind_proxy = EndpointAddr::new(slow.underlay_addr().id).with_ip_addr(proxy);

    // Every node holds the vector of every other one, as gossip does; alice holds the vector of the
    // slow relay with the address of the proxy.
    let relay_links = vec![(alice.id, FIXED), (bob.id, FIXED)];
    // Every link is named by both of its ends: bob names both relays, as they name it.
    let bob_links = vec![(slow_id, FIXED), (fast_id, FIXED)];
    let vectors = [
        slow.link_vector(app_links(&relay_links)),
        fast.link_vector(app_links(&relay_links)),
        bob.handle.link_vector(app_links(&bob_links)),
    ];
    for handle in [&slow, &fast, &bob.handle] {
        for vector in &vectors {
            let _ = handle.feed_topology(vector.clone());
        }
    }
    let _ = alice
        .handle
        .feed_topology(vector_at(&slow_secret, slow_behind_proxy, &relay_links));
    let _ = alice.handle.feed_topology(vectors[1].clone());
    let _ = alice.handle.feed_topology(vectors[2].clone());
    let tick = |node: &Node| {
        let neighbors = [AppId::new(slow_id), AppId::new(fast_id)];
        let links: Vec<(AppId, u32)> = match mode {
            Mode::Fixed => neighbors.map(|id| (id, FIXED)).to_vec(),
            Mode::Measured => {
                let measured = node.handle.link_costs(neighbors, CostRefresh::Measure);
                measured.collect()
            }
        };
        let vector = node.handle.link_vector(links.clone());
        for handle in [&node.handle, &slow, &fast, &bob.handle] {
            let _ = handle.feed_topology(vector.clone());
        }
        links
    };
    let mut fed = tick(&alice);

    let echo = Router::builder(bob.app.clone())
        .accept(ECHO_ALPN, Echo)
        .spawn();
    let connecting = time::timeout(
        Duration::from_secs(30),
        alice.app.connect(bob.id, ECHO_ALPN),
    );
    let connected = connecting.await.expect("connect timed out");
    let connection = connected.expect("connect over multihop");

    let started = Instant::now();
    let mut last_tick = Instant::now();
    let mut steady = Vec::new();
    let mut switched_after = None;
    while started.elapsed() < RUN {
        let took = echo_time(&connection).await;
        if started.elapsed() >= STEADY_FROM {
            steady.push(took);
        }
        if last_tick.elapsed() >= TICK {
            fed = tick(&alice);
            last_tick = Instant::now();
        }
        let on_fast = alice.handle.next_hop_of(AppId::new(bob.id)) == Some(AppId::new(fast_id));
        if on_fast && switched_after.is_none() {
            switched_after = Some(started.elapsed());
        }
        time::sleep(Duration::from_millis(100)).await;
    }
    let first_hop = match alice.handle.next_hop_of(AppId::new(bob.id)) {
        Some(hop) if hop == AppId::new(slow_id) => FirstHop::Slow,
        Some(hop) if hop == AppId::new(fast_id) => FirstHop::Fast,
        _ => FirstHop::Other,
    };
    // The costs of the last vector that alice fed to the mesh, which the route was taken on.
    let cost_of = |id: EndpointId| {
        fed.iter()
            .find(|(neighbor, _)| *neighbor == AppId::new(id))
            .map_or(0, |(_, cost)| *cost)
    };
    let steady_rtt = median(steady);
    let switched: String =
        switched_after.map_or_else(|| "never".to_owned(), |at| at.as_millis().to_string());
    let steady_ms = steady_rtt.as_secs_f64() * 1_000.0;
    eprintln!(
        "MEASURE mode={mode:?} first_hop={first_hop:?} steady_echo_ms={steady_ms:.1} switched_after_ms={switched} costs=slow:{} fast:{}",
        cost_of(slow_id),
        cost_of(fast_id),
    );

    connection.close(0u32.into(), b"done");
    echo.shutdown().await.expect("shutdown echo router");
    for node in [alice, bob] {
        node.app.close().await;
        node.handle.close().await;
    }
    slow.close().await;
    fast.close().await;
    (first_hop, steady_rtt)
}

#[test]
fn a_measured_cost_moves_the_route_off_a_slow_relay_that_a_fixed_cost_keeps() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (fixed_hop, fixed_rtt) = run(Mode::Fixed, [41, 42, 43, 44]).await;
        let (measured_hop, measured_rtt) = run(Mode::Measured, [51, 52, 53, 54]).await;
        assert_eq!(
            fixed_hop,
            FirstHop::Slow,
            "with fixed costs the tie goes to the slow relay"
        );
        assert_eq!(
            measured_hop,
            FirstHop::Fast,
            "with measured costs the route moves to the fast relay"
        );
        assert!(
            measured_rtt + DELAY / 2 < fixed_rtt,
            "the route over the fast relay echoes faster: measured {measured_rtt:?}, fixed {fixed_rtt:?}"
        );
    });
}
