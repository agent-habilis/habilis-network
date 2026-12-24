//! A **public** mesh on the first relay of its ladder, and a joiner that this relay refuses because
//! it is full.
//!
//! A full relay keeps the clients that it has and refuses each new one. The members of the mesh stay
//! on it, and so does the beacon. The joiner walks to the next relay of the ladder, where nobody
//! serves the rendezvous, and claims it there. The joiner cannot reach the first relay, so only a
//! member that is on it can join the two groups.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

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
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// How long the mesh has to form on the first relay.
const FORM_DEADLINE: Duration = Duration::from_mins(1);

/// How long the joiner has to mesh with the members on the full relay.
const MESH_DEADLINE: Duration = Duration::from_mins(3);

/// The quiet moment before the nodes leave: the gossip of the join is done by then.
const QUIET: Duration = Duration::from_secs(3);

/// The access rule of a relay that can be full: then it refuses each new client, and the clients
/// that it has stay.
#[derive(Debug)]
struct Gate {
    full: Arc<AtomicBool>,
}

impl AccessControl for Gate {
    async fn on_connect(&self, _request: &ClientRequest) -> Access {
        if self.full.load(Ordering::SeqCst) {
            return Access::Deny {
                reason: Some("relay full".to_owned()),
            };
        }
        Access::Allow
    }
}

/// A plain-HTTP relay on a loopback port, with the flag that makes it full.
async fn spawn_relay_that_fills() -> (RelayUrl, Server, Arc<AtomicBool>) {
    // The relay reads the flag that the test sets.
    let full = Arc::new(AtomicBool::new(false));
    let mut relay = RelayConfig::new((Ipv4Addr::LOCALHOST, 0));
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
    async fn create(nick: &str, ladder: &[RelayUrl]) -> Self {
        let urls: Vec<String> = ladder.iter().map(ToString::to_string).collect();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let options: membership::JoinOptions = options.transport(vec![
            Transport::Udp,
            Transport::WebRtc,
            Transport::Multihop,
            Transport::Relay,
        ]);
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

async fn a_joiner_that_the_first_relay_refuses() {
    habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Failed to connect to relay server",
    );
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Dropped datagram(s): ActiveRelayActor closed",
    );
    let (first, _first_server, full) = spawn_relay_that_fills().await;
    let (second, _second_server) = test_relay::spawn_plain().await.expect("local relay");

    let creator = Member::create("creator", &[first, second]).await;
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
    let late = Member::join_mesh("late", &mesh).await;
    let meshed = wait_for_neighbor(&late, &["creator", "early"], MESH_DEADLINE).await;
    let late_claimed = logged(&late.short_id(), "beacon assumed");

    time::sleep(QUIET).await;
    let _ = late.membership.node.leave().await;
    let _ = early.membership.node.leave().await;
    let _ = creator.membership.node.leave().await;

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

/// **A joiner that a full relay refuses meets the mesh that is on that relay.** The joiner is on the
/// next relay of the ladder, and a holder on the full relay finds it there.
#[test]
#[ignore = "timed; enable after 10 local runs, see PR body"]
fn a_joiner_refused_by_a_full_relay_meshes_with_the_members_on_it() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::beacon=debug",
    );
    habilis_network_test_tracing::run_multi_thread(
        guard,
        4,
        a_joiner_that_the_first_relay_refuses(),
    );
}
