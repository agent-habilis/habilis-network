//! Members of one **public** mesh, each on the relay that is the fastest for it.
//!
//! The list has 3 relays, each behind a proxy that adds a delay. The first is where the beacon
//! waits. The second is the fastest when the creator starts, and the third when the joiner starts.
//! The joiner knows only the mesh id.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Blocking, Inspect, InspectTest, Membership, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::util::tuning::MIN_MAX_CONNECTIONS;
use iroh_relay::server::Server;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::{task, time};

/// How long a member has to move to its fastest relay.
const HOME_DEADLINE: Duration = Duration::from_secs(30);

/// How long the joiner has to mesh with the creator.
const MESH_DEADLINE: Duration = Duration::from_mins(1);

/// The delay of a near relay and of a far one, each way.
const NEAR_MS: u64 = 0;
const FAR_MS: u64 = 80;

/// A local relay behind a proxy with a delay that the test sets.
struct DelayedRelay {
    url: RelayUrl,
    /// The test sets it and each proxied connection reads it, so both own it.
    delay_ms: Arc<AtomicU64>,
    _server: Server,
}

impl DelayedRelay {
    async fn spawn(delay_ms: u64) -> Self {
        let (real, server) = test_relay::spawn_plain().await.expect("a local relay");
        let target = real.port().expect("the relay URL has a port");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free loopback port");
        let port = listener.local_addr().expect("the bound address").port();
        // The proxy reads the delay that the test sets.
        let delay = Arc::new(AtomicU64::new(delay_ms));
        let of_proxy = Arc::clone(&delay);
        task::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(relay) = TcpStream::connect((Ipv4Addr::LOCALHOST, target)).await else {
                    continue;
                };
                let (from_client, to_client) = client.into_split();
                let (from_relay, to_relay) = relay.into_split();
                task::spawn(forward(from_client, to_relay, Arc::clone(&of_proxy)));
                task::spawn(forward(from_relay, to_client, Arc::clone(&of_proxy)));
            }
        });
        let url: RelayUrl = format!("http://127.0.0.1:{port}/")
            .parse()
            .expect("a literal http URL parses");
        Self {
            url,
            delay_ms: delay,
            _server: server,
        }
    }

    fn set_delay(&self, delay_ms: u64) {
        self.delay_ms.store(delay_ms, Ordering::SeqCst);
    }
}

/// Copy bytes with the delay that the test set.
async fn forward(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, delay_ms: Arc<AtomicU64>) {
    let mut buffer = vec![0; 64 * 1024];
    while let Ok(read) = from.read(&mut buffer).await {
        let Some(bytes) = buffer.get(..read).filter(|bytes| !bytes.is_empty()) else {
            return;
        };
        time::sleep(Duration::from_millis(delay_ms.load(Ordering::SeqCst))).await;
        if to.write_all(bytes).await.is_err() {
            return;
        }
    }
}

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
}

impl Member {
    async fn open(options: &membership::JoinOptions) -> Self {
        let (sink, events) = membership::json_sink();
        let membership = membership::join(options, sink)
            .await
            .expect("open a member");
        Self {
            membership,
            _events: events,
        }
    }

    fn options(nick: &str) -> membership::JoinOptions {
        membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .max_connections(MIN_MAX_CONNECTIONS)
    }

    /// Take UDP away from every member of this process.
    async fn block_udp(&self) {
        self.membership
            .request(|reply| {
                Request::Blocking(Blocking::BlockUdp {
                    blocked: true,
                    reply,
                })
            })
            .await
            .expect("the loop answers");
    }

    /// Wait until the connection of this member to `peer` runs on a relay.
    async fn reaches_by_relay(&self, peer: &str) -> bool {
        let started = Instant::now();
        while started.elapsed() < MESH_DEADLINE {
            let rung = self
                .membership
                .request(|reply| {
                    Request::InspectTest(InspectTest::SelectedRung {
                        peer: peer.to_owned(),
                        reply,
                    })
                })
                .await;
            if rung.ok().flatten() == Some("relay") {
                return true;
            }
            time::sleep(Duration::from_millis(200)).await;
        }
        false
    }

    /// Wait until this member has a gossip neighbor with the nickname `nick`.
    async fn meets(&self, nick: &str) -> bool {
        let started = Instant::now();
        while started.elapsed() < MESH_DEADLINE {
            let snapshot = self
                .membership
                .request(|reply| Request::Inspect(Inspect::Topology { reply }))
                .await
                .expect("the loop answers");
            let mut links = snapshot.peers.iter().filter(|link| link.neighbor);
            if links.any(|link| link.nickname.as_deref() == Some(nick)) {
                return true;
            }
            time::sleep(Duration::from_millis(200)).await;
        }
        false
    }
}

/// How many times a member moved its home from `from` to `to`.
fn moves(from: &RelayUrl, to: &RelayUrl) -> usize {
    let (from, to) = (format!("from={from} "), format!("to={to} "));
    let logs = habilis_network_test_tracing::captured_logs();
    let moved = logs
        .lines()
        .filter(|line| line.contains("peer endpoint moves"));
    moved
        .filter(|line| line.contains(&from) && line.contains(&to))
        .count()
}

/// Wait until a member chose `home` as its first home.
async fn wait_for_home(home: &RelayUrl) -> bool {
    wait_for_line("peer endpoint homes on a relay rung", home).await
}

/// Wait until the follower of a member on `home` read its first speeds of the list. It reads them
/// once it is on its home, and a measurement that it made later would see the new delays.
async fn wait_for_first_read(home: &RelayUrl) -> bool {
    wait_for_line("peer endpoint read the speeds of its list", home).await
}

/// Wait until a line says `message` of `relay`.
async fn wait_for_line(message: &str, relay: &RelayUrl) -> bool {
    let of_relay = format!("relay={relay}");
    let started = Instant::now();
    while started.elapsed() < HOME_DEADLINE {
        let logs = habilis_network_test_tracing::captured_logs();
        let mut lines = logs.lines().filter(|line| line.contains(message));
        if lines.any(|line| line.split_whitespace().any(|field| field == of_relay)) {
            return true;
        }
        time::sleep(Duration::from_millis(200)).await;
    }
    false
}

/// **Members on different relays form a mesh from the mesh id alone.** Each one homes on its own
/// fastest relay, and the joiner finds the mesh by the first relay of the list. UDP is blocked
/// before the joiner starts, so they meet and stay linked by the relay of the other one.
#[test]
fn two_members_on_different_fastest_relays_form_a_mesh() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::lookup=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
        let meeting = DelayedRelay::spawn(FAR_MS).await;
        let second = DelayedRelay::spawn(NEAR_MS).await;
        let third = DelayedRelay::spawn(FAR_MS).await;
        let list = [&meeting, &second, &third].map(|relay| relay.url.to_string());

        let options: membership::JoinOptions = Member::options("creator")
            .lookup(vec![Lookup::Relay])
            .transport(vec![Transport::Udp, Transport::Relay])
            .relay_urls(list.to_vec());
        let creator = Member::open(&options).await;
        let creator_home = wait_for_home(&second.url).await;
        // Before the joiner exists, so that no path between the two members is ever over UDP.
        creator.block_udp().await;
        let creator_read = wait_for_first_read(&second.url).await;

        second.set_delay(FAR_MS);
        third.set_delay(NEAR_MS);
        // The joiner is another process in real use, so it measures for itself.
        test_relay::forget_relay_speeds();
        let mesh = creator.membership.node.mesh_id().to_string();
        let joiner = Member::open(&Member::options("joiner").mesh(Some(mesh))).await;
        let joiner_home = wait_for_home(&third.url).await;
        let meshed = joiner.meets("creator").await && creator.meets("joiner").await;
        let by_relay =
            joiner.reaches_by_relay("creator").await && creator.reaches_by_relay("joiner").await;
        let creator_left = moves(&second.url, &meeting.url) + moves(&second.url, &third.url);

        let _ = joiner.membership.node.leave().await;
        let _ = creator.membership.node.leave().await;

        assert!(creator_home, "the creator is not on its fastest relay");
        assert!(creator_read, "the creator read no speeds of its list");
        assert!(joiner_home, "the joiner is not on its fastest relay");
        assert!(meshed, "the members on different relays formed no mesh");
        assert!(by_relay, "the members do not reach each other by relay");
        assert_eq!(creator_left, 0, "the creator left its relay");
    });
}
