//! A **public** mesh on the first relay of its ladder, and a joiner that this relay refuses because
//! it is full.
//!
//! A full relay keeps the clients that it has and refuses each new one. The members of the mesh stay
//! on it, and so does the beacon. The joiner walks to the next relay of the ladder, where nobody
//! serves the rendezvous, and claims it there. The joiner cannot reach the first relay, so only a
//! member that is on it can join the two groups.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::future;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Inspect, Membership, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::topology::TopologySnapshot;
use habilis_network::util::tuning::MIN_MAX_CONNECTIONS;
use iroh_relay::server::{Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::time;

/// How long the mesh has to form on the first relay.
const FORM_DEADLINE: Duration = Duration::from_mins(1);

/// How long the joiner has to mesh with the members on the full relay.
const MESH_DEADLINE: Duration = Duration::from_mins(3);

/// The quiet moment before the nodes leave: the gossip of the join is done by then.
const QUIET: Duration = Duration::from_secs(3);

/// What the slow relay adds to each chunk, in each direction: more than any local relay takes to
/// answer.
const SLOW_RELAY_DELAY: Duration = Duration::from_millis(200);

/// The access rule of a relay that can be full: then it refuses each new client, and the clients
/// that it has stay.
#[derive(Debug)]
struct Gate {
    /// The test sets it and the relay reads it, so both own it.
    full: Arc<AtomicBool>,
}

impl AccessControl for Gate {
    fn on_connect(&self, _request: &ClientRequest) -> impl Future<Output = Access> + Send {
        future::ready(if self.full.load(Ordering::SeqCst) {
            Access::Deny {
                reason: Some("relay full".to_owned()),
            }
        } else {
            Access::Allow
        })
    }
}

/// A plain-HTTP relay on a loopback port, with the flag that makes it full.
async fn spawn_relay_that_fills() -> (RelayUrl, Server, Arc<AtomicBool>) {
    // The relay reads the flag that the test sets.
    let full = Arc::new(AtomicBool::new(false));
    let mut relay = RelayConfig::new((Ipv4Addr::LOCALHOST, 0));
    // The relay config takes a shared access rule.
    relay.access = Arc::new(Gate {
        full: Arc::clone(&full),
    });
    let mut config = ServerConfig::default();
    config.relay = Some(relay);
    config.quic = None;
    let server = Server::spawn(config).await.expect("local relay");
    let address = server.http_addr().expect("the relay serves HTTP");
    let url = format!("http://{address}/")
        .parse()
        .expect("a literal http URL parses");
    (url, server, full)
}

/// Copy `from` to `to`, each chunk [`SLOW_RELAY_DELAY`] after it came, in order.
async fn copy_late(mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
    let (queue, mut due) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some((at, chunk)) = due.recv().await {
            time::sleep_until(at).await;
            let chunk: Vec<u8> = chunk;
            if to.write_all(&chunk).await.is_err() {
                return;
            }
        }
    });
    let mut buffer = [0_u8; 4096];
    while let Ok(read @ 1..) = from.read(&mut buffer).await {
        let Some(chunk) = buffer.get(..read) else {
            return;
        };
        let at = time::Instant::now() + SLOW_RELAY_DELAY;
        if queue.send((at, chunk.to_vec())).is_err() {
            return;
        }
    }
}

/// A slow way to the relay at `relay`: a member that homes on its fastest relay takes another one.
async fn slow_front(relay: &RelayUrl) -> RelayUrl {
    let port = relay.port().expect("a local relay has a port");
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a free loopback port");
    let address = listener.local_addr().expect("the bound address");
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let server = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                .await
                .expect("the relay accepts");
            let (client_read, client_write) = client.into_split();
            let (server_read, server_write) = server.into_split();
            tokio::spawn(copy_late(client_read, server_write));
            tokio::spawn(copy_late(server_read, client_write));
        }
    });
    format!("http://{address}/")
        .parse()
        .expect("a literal http URL parses")
}

/// What the relays of the mesh carry.
#[derive(Debug, Clone, Copy)]
enum Payload {
    /// The relays carry the messages of the mesh too.
    OnRelay,
    /// The relays are for lookup only: a link needs a direct path.
    DirectOnly,
    /// The relays are for lookup only, and the members have UDP and no other path.
    UdpOnly,
}

/// The relays after the first one, in order.
#[derive(Debug, Clone, Copy)]
enum Later {
    /// One relay that takes every client.
    Live,
    /// A relay that is down, and then one that takes every client.
    DownThenLive,
    /// A slow relay, and then a fast one. The joiner claims the rendezvous on the slow one, the
    /// first that answers. A member that homes on its fastest relay is on the fast one.
    SlowThenLive,
}

/// What the member that holds the rendezvous does when its relay is full.
#[derive(Debug, Clone, Copy)]
enum Holder {
    /// It stays on the full relay.
    Stays,
    /// It leaves the mesh, and the full relay refuses the beacon of the member that takes over.
    Leaves,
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

    /// The creator of a mesh whose relay ladder is `ladder`: the policy `Eager`.
    async fn create(nick: &str, ladder: &[RelayUrl], payload: Payload) -> Self {
        let urls: Vec<String> = ladder.iter().map(ToString::to_string).collect();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let mut transports = vec![Transport::Udp];
        if !matches!(payload, Payload::UdpOnly) {
            transports.extend([Transport::WebRtc, Transport::Multihop]);
        }
        if matches!(payload, Payload::OnRelay) {
            transports.push(Transport::Relay);
        }
        let options: membership::JoinOptions = options.transport(transports);
        let options: membership::JoinOptions = options
            .relay_urls(urls)
            .max_connections(MIN_MAX_CONNECTIONS);
        Self::open(&options).await
    }

    /// A joiner by the mesh id alone: the lookups come from the id, which names the relays.
    async fn join_mesh(nick: &str, mesh: &str) -> Self {
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()));
        let options = options.mesh(Some(mesh.to_owned()));
        Self::open(&options.max_connections(MIN_MAX_CONNECTIONS)).await
    }

    /// The short id that the beacon lines of the log name this member by.
    fn short_id(&self) -> String {
        self.membership.node.endpoint_id().fmt_short().to_string()
    }

    async fn snapshot(&self) -> TopologySnapshot {
        self.membership
            .request(|reply| Request::Inspect(Inspect::Topology { reply }))
            .await
            .expect("the loop answers")
    }

    /// Whether this member has a gossip neighbor with the nickname `nick`.
    async fn has_neighbor(&self, nick: &str) -> bool {
        let snapshot = self.snapshot().await;
        let mut links = snapshot.peers.iter().filter(|link| link.neighbor);
        links.any(|link| link.nickname.as_deref() == Some(nick))
    }
}

/// Whether the capture holds a line with `needle` and the short id `node`.
fn logged(node: &str, needle: &str) -> bool {
    let logs = habilis_network_test_tracing::captured_logs();
    logs.lines()
        .any(|line| line.contains(needle) && line.contains(node))
}

/// Wait until the capture holds a line with `needle` and the short id `node`, or the deadline passes.
async fn wait_for_line(node: &str, needle: &str, deadline: Duration) -> bool {
    let started = Instant::now();
    loop {
        if logged(node, needle) {
            return true;
        }
        if started.elapsed() >= deadline {
            return false;
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// The URL of a port that nothing listens on.
async fn url_of_a_relay_that_is_down() -> RelayUrl {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a free loopback port");
    let port = listener.local_addr().expect("the bound address").port();
    format!("http://127.0.0.1:{port}/")
        .parse()
        .expect("a literal http URL parses")
}

async fn a_joiner_that_the_first_relay_refuses(later: Later, payload: Payload, holder: Holder) {
    habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Failed to connect to relay server",
    );
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Dropped datagram(s): ActiveRelayActor closed",
    );
    // The proof that the first relay refused the joiner.
    habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
    let (first, _first_server, full) = spawn_relay_that_fills().await;
    let (second, _second_server) = test_relay::spawn_plain().await.expect("local relay");
    let (third, _third_server) = test_relay::spawn_plain().await.expect("local relay");

    let ladder = match later {
        Later::Live => vec![first, second],
        Later::DownThenLive => vec![first, url_of_a_relay_that_is_down().await, second],
        Later::SlowThenLive => vec![first, slow_front(&second).await, third],
    };
    let creator = Member::create("creator", &ladder, payload).await;
    let mesh = creator.membership.node.mesh_id().to_string();
    let creator_id = creator.short_id();
    let holds = wait_for_line(&creator_id, "beacon assumed", FORM_DEADLINE).await;
    assert!(holds, "the creator never held the rendezvous");
    let early = Member::join_mesh("early", &mesh).await;
    let formed = wait_for_neighbor(&early, &["creator"], FORM_DEADLINE).await;
    assert!(formed.is_some(), "the mesh never formed on the first relay");
    // The holder asks who serves its rung from an endpoint that it keeps: a mesh that has run for a
    // while has it, connected, before its relay is full.
    let asked = wait_for_line(&creator_id, "holder probe: ours", FORM_DEADLINE).await;
    assert!(asked, "the holder never read its own rung");

    full.store(true, Ordering::SeqCst);
    let staying_creator = match holder {
        Holder::Stays => Some(creator),
        Holder::Leaves => {
            let _ = creator.membership.node.leave().await;
            None
        }
    };
    let late = Member::join_mesh("late", &mesh).await;
    let members: &[&str] = match holder {
        Holder::Stays => &["creator", "early"],
        Holder::Leaves => &["early"],
    };
    let meshed = wait_for_neighbor(&late, members, MESH_DEADLINE).await;
    println!("meshed after {meshed:?}");
    let late_claimed = logged(&late.short_id(), "beacon assumed");

    time::sleep(QUIET).await;
    let _ = late.membership.node.leave().await;
    let _ = early.membership.node.leave().await;
    if let Some(member) = staying_creator {
        let _ = member.membership.node.leave().await;
    }

    assert!(
        meshed.is_some(),
        "the joiner has no neighbor in the mesh on the full relay after {MESH_DEADLINE:?} (it claimed the rendezvous: {late_claimed})"
    );
}

/// Wait until `member` has a gossip neighbor with a nickname of `nicks`. Returns how long it took,
/// or `None` when the deadline passes.
async fn wait_for_neighbor(
    member: &Member,
    nicks: &[&str],
    deadline: Duration,
) -> Option<Duration> {
    let started = Instant::now();
    while started.elapsed() < deadline {
        for nick in nicks {
            if member.has_neighbor(nick).await {
                return Some(started.elapsed());
            }
        }
        time::sleep(Duration::from_millis(500)).await;
    }
    None
}

fn run(later: Later, payload: Payload, holder: Holder) {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::beacon=debug",
    );
    habilis_network_test_tracing::run_multi_thread(
        guard,
        4,
        a_joiner_that_the_first_relay_refuses(later, payload, holder),
    );
}

/// **A joiner that a full relay refuses meets the mesh that is on that relay.** The joiner is on the
/// next relay of the ladder, and the holder on the full relay finds it there.
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn a_joiner_refused_by_a_full_relay_meshes_with_the_members_on_it() {
    run(Later::Live, Payload::OnRelay, Holder::Stays);
}

/// **The holder asks the relays after the next one too.** The next relay is down, so the joiner is on
/// the third.
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn a_joiner_on_the_third_relay_meshes_with_the_members_on_the_full_one() {
    run(Later::DownThenLive, Payload::OnRelay, Holder::Stays);
}

/// **A mesh whose relays are for lookup only merges too.** The link waits for a direct path.
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn a_joiner_refused_by_a_full_relay_meshes_over_a_direct_path() {
    run(Later::Live, Payload::DirectOnly, Holder::Stays);
}

/// **A joiner meets the mesh when the holder on the full relay left.** The member that stays cannot
/// put its beacon on the full relay.
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn a_joiner_meshes_with_the_member_that_the_holder_left_on_a_full_relay() {
    run(Later::Live, Payload::OnRelay, Holder::Leaves);
}

/// **The holder finds a member whose own home is not the relay of its beacon.** The joiner holds the
/// rendezvous on the slow relay, and homes on the fast one if it takes the fastest relay.
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn a_joiner_whose_home_is_not_the_relay_of_its_beacon_meshes() {
    run(Later::SlowThenLive, Payload::OnRelay, Holder::Stays);
}

/// **Two members with UDP and no other path merge on a mesh whose relays are for lookup only.**
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn members_with_udp_only_mesh_over_a_direct_path() {
    run(Later::Live, Payload::UdpOnly, Holder::Stays);
}
