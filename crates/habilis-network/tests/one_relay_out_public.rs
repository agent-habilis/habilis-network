//! A **public** mesh on the first relay of a list of 3, and a joiner for which that relay is out.
//!
//! 2 members are in the mesh: the creator, which holds the rendezvous, and a second one. The first
//! relay is the home of both, as the first one of the list that answers. Then the first relay goes out and a third node joins by the mesh id. Relay lookup is the only lookup, so
//! nothing else finds the mesh. The joiner and the members must see 1 roster of 3 in a short time,
//! and 1 member only must hold the rendezvous.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod filling_relay;
mod relay_noise;

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use std::{env, fs, future};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Inspect, Membership, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::Lookup;
use habilis_network::util::tuning::MIN_MAX_CONNECTIONS;
use iroh_relay::server::Server;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;
use tokio::{io, time};

/// How long the mesh has to form on the first relay.
const FORM_DEADLINE: Duration = Duration::from_mins(1);

/// How long the joiner and the members have to see 1 roster of 3, from the start of the join.
const LINK_DEADLINE: Duration = Duration::from_secs(20);

/// The same, when the first relay stops: well before the beacon moves to another relay.
const DOWN_LINK_DEADLINE: Duration = Duration::from_secs(10);

/// How long each member has to name its home, after the mesh formed. The walk that names it runs
/// off the event loop, so on a busy computer its line comes after the roster.
const HOME_DEADLINE: Duration = Duration::from_secs(30);

/// How many times the setup is made until both members have their home on the first relay.
const SETUPS: u32 = 3;

/// The quiet moment before the holders are counted: the close of a shed beacon is done by then.
const QUIET: Duration = Duration::from_secs(3);

/// The tests of this binary share the captured log, so they run 1 at a time.
static SERIAL: Mutex<()> = Mutex::const_new(());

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

    /// The creator of a mesh with the relay list `ladder`, and relay lookup only.
    async fn create(nick: &str, ladder: &[RelayUrl]) -> Self {
        let urls: Vec<String> = ladder.iter().map(ToString::to_string).collect();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let options: membership::JoinOptions = options
            .relay_urls(urls)
            .max_connections(MIN_MAX_CONNECTIONS);
        Self::open(&options).await
    }

    /// A joiner by the mesh id alone: the lookup and the relay list come from the id.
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

    async fn roster_size(&self) -> usize {
        self.membership
            .request(|reply| Request::Inspect(Inspect::PeerCount { reply }))
            .await
            .expect("the loop answers")
    }
}

/// How the first relay goes out.
#[derive(Debug, Clone, Copy)]
enum Outage {
    /// It refuses each new client and keeps the ones that it has.
    Full,
    /// A new connection to it is refused at once. The connections that are open stay.
    Refused,
    /// A new connection to it gets no answer. The connections that are open stay.
    Silent,
    /// It stops.
    Down,
}

/// The first relay, with what takes it out.
enum FirstRelay {
    // The relay reads the flag that the test sets.
    Full(Server, Arc<AtomicBool>),
    Blocked(Server, mpsc::Sender<oneshot::Sender<()>>),
    Down(Server),
}

/// A TCP proxy in front of `upstream`. After a message on the returned channel, which it answers
/// once it has applied the outage, it blocks each new
/// connection and keeps the open ones: with `refuse` it stops listening, so that a connect is
/// refused; without it, a new connection is accepted and then gets no byte.
async fn spawn_proxy_that_blocks(
    upstream: &RelayUrl,
    refuse: bool,
) -> (RelayUrl, mpsc::Sender<oneshot::Sender<()>>) {
    let host = upstream.host_str().expect("the relay URL has a host");
    let port = upstream.port().expect("the relay URL has a port");
    let target = format!("{host}:{port}");
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a free loopback port");
    let address = listener.local_addr().expect("the bound address");
    let (block, mut blocked): (mpsc::Sender<oneshot::Sender<()>>, _) = mpsc::channel(1);
    // The task ends with the runtime of the test, and its connections with it.
    tokio::spawn(async move {
        let mut connections = JoinSet::new();
        let applied = loop {
            tokio::select! {
                applied = blocked.recv() => break applied,
                accepted = listener.accept() => {
                    let Ok((mut client, _)) = accepted else { break None };
                    let target = target.clone();
                    connections.spawn(async move {
                        if let Ok(mut server) = TcpStream::connect(target).await {
                            // An error here is one side that closed, which ends the connection.
                            drop(io::copy_bidirectional(&mut client, &mut server).await);
                        }
                    });
                }
            }
        };
        // From here no connection is forwarded any more.
        let applied = || applied.map(|applied| applied.send(()));
        if refuse {
            drop(listener);
            applied();
        } else {
            applied();
            let mut held: Vec<TcpStream> = Vec::new();
            while let Ok((client, _)) = listener.accept().await {
                held.push(client);
            }
        }
        // The open connections stay as long as this task does.
        let () = future::pending().await;
    });
    let url = format!("http://{address}/")
        .parse()
        .expect("a literal http URL parses");
    (url, block)
}

/// How many beacons are up in this process: each one that started, less each one that closed.
fn beacons_up() -> usize {
    let logs = habilis_network_test_tracing::captured_logs();
    let started = logs.matches("beacon role active").count();
    let closed = logs.matches("beacon closed").count();
    started.saturating_sub(closed)
}

/// Wait until the capture holds a line with `needle` and the short id `node`, or the deadline passes.
async fn wait_for_line(node: &str, needle: &str, deadline: Duration) -> bool {
    let started = Instant::now();
    while started.elapsed() < deadline {
        let logs = habilis_network_test_tracing::captured_logs();
        if logs
            .lines()
            .any(|line| line.contains(needle) && line.contains(node))
        {
            return true;
        }
        time::sleep(Duration::from_millis(250)).await;
    }
    false
}

/// Wait until each member of `members` has a roster of `size`. Returns `false` when `deadline`
/// passes since `started`, which bounds each read too. `most_beacons` takes the most beacons that
/// were up at once on the way.
async fn wait_for_roster(
    members: &[&Member],
    size: usize,
    started: Instant,
    deadline: Duration,
    most_beacons: &mut usize,
) -> bool {
    let formed = async {
        loop {
            *most_beacons = (*most_beacons).max(beacons_up());
            let mut all = true;
            for member in members {
                all &= member.roster_size().await == size;
            }
            if all {
                return;
            }
            time::sleep(Duration::from_millis(250)).await;
        }
    };
    let left = deadline.saturating_sub(started.elapsed());
    time::timeout(left, formed).await.is_ok()
}

fn allow_relay_warnings(outage: Outage) {
    if matches!(outage, Outage::Down) {
        // The ask of the holder can be in its handshake with the first relay at the moment when
        // the test stops that relay. Only this case stops a relay.
        habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Failed to handshake with relay server: Stream closed by server",
        );
    }
    relay_noise::allow_a_relay_client_that_left_mid_handshake();
    habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Failed to connect to relay server",
    );
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Lost connection to relay server",
    );
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Dropped datagram(s): ActiveRelayActor closed",
    );
}

/// The first relay of the list and the URL that names it.
async fn first_relay(outage: Outage) -> (RelayUrl, FirstRelay) {
    match outage {
        Outage::Full => {
            let (url, server, full) = filling_relay::spawn_relay_that_fills().await;
            (url, FirstRelay::Full(server, full))
        }
        Outage::Refused | Outage::Silent => {
            let (upstream, server) = test_relay::spawn_plain().await.expect("local relay");
            let refuse = matches!(outage, Outage::Refused);
            let (url, block) = spawn_proxy_that_blocks(&upstream, refuse).await;
            (url, FirstRelay::Blocked(server, block))
        }
        Outage::Down => {
            let (url, server) = test_relay::spawn_plain().await.expect("local relay");
            (url, FirstRelay::Down(server))
        }
    }
}

/// Take the first relay out. Returns the server that must stay up.
async fn take_out(first: FirstRelay) -> Option<Server> {
    match first {
        FirstRelay::Full(server, full) => {
            full.store(true, Ordering::SeqCst);
            Some(server)
        }
        FirstRelay::Blocked(server, block) => {
            let (applied, done) = oneshot::channel();
            block.send(applied).await.expect("the proxy runs");
            done.await.expect("the proxy applied the outage");
            Some(server)
        }
        FirstRelay::Down(server) => {
            server.shutdown().await.expect("the relay stops");
            None
        }
    }
}

/// The home that each member of this process named, once `members` lines are there or at
/// [`HOME_DEADLINE`].
async fn home_lines(members: usize) -> Vec<String> {
    let end = Instant::now() + HOME_DEADLINE;
    loop {
        let logs = habilis_network_test_tracing::captured_logs();
        let named = logs
            .lines()
            .filter(|line| line.contains("selected bootstrap relay rung"));
        let lines: Vec<String> = named.map(str::to_owned).collect();
        if lines.len() >= members || Instant::now() >= end {
            return lines;
        }
        time::sleep(Duration::from_millis(50)).await;
    }
}

/// The mesh of 2 members before the first relay goes out, and the relays of its list.
struct Formed {
    state: FirstRelay,
    _second_server: Server,
    _third_server: Server,
    creator: Member,
    early: Member,
    mesh: String,
    creator_id: String,
}

/// Form the mesh with both members at home on the first relay. The outage needs that, and the test
/// does not prove it: the first relay of the list is the home only when it answers in time, which
/// a busy computer does not promise. A setup with another home is closed and made again.
async fn form_on_the_first_relay(outage: Outage) -> Formed {
    for setup in 1..=SETUPS {
        habilis_network_test_tracing::clear_captured_logs();
        let (first, state) = first_relay(outage).await;
        let (second, second_server) = test_relay::spawn_plain().await.expect("local relay");
        let (third, third_server) = test_relay::spawn_plain().await.expect("local relay");

        let ladder = [first.clone(), second, third];
        let creator = Member::create("creator", &ladder).await;
        let mesh = creator.membership.node.mesh_id().to_string();
        let creator_id = creator.short_id();
        let holds = wait_for_line(&creator_id, "beacon assumed", FORM_DEADLINE).await;
        assert!(holds, "the creator never held the rendezvous");
        let early = Member::join_mesh("early", &mesh).await;
        let mut most_beacons = 0;
        let pair = [&creator, &early];
        let now = Instant::now();
        let formed = wait_for_roster(&pair, 2, now, FORM_DEADLINE, &mut most_beacons).await;
        assert!(formed, "the mesh never formed on the first relay");
        // The holder reads its own rung as its own: the first relay serves its beacon.
        let serves = wait_for_line(&creator_id, "holder probe: ours", FORM_DEADLINE).await;
        assert!(serves, "the holder never read its own rung");

        let homes = home_lines(pair.len()).await;
        assert!(
            homes.len() <= pair.len(),
            "a member named its home again: {homes:#?}"
        );
        let url = first.to_string();
        let on_first = homes.iter().all(|line| line.contains(&url));
        if homes.len() == pair.len() && on_first {
            return Formed {
                state,
                _second_server: second_server,
                _third_server: third_server,
                creator,
                early,
                mesh,
                creator_id,
            };
        }
        println!("setup {setup} of {SETUPS}: not both members at home on {first}: {homes:#?}");
        let _ = early.membership.node.leave().await;
        let _ = creator.membership.node.leave().await;
    }
    panic!("no setup of {SETUPS} had both members at home on the first relay");
}

/// Whether a node of this process started the LAN or the DHT lookup.
fn another_lookup_ran() -> bool {
    let logs = habilis_network_test_tracing::captured_logs();
    logs.contains("mDNS address-lookup wired") || logs.contains("mainline DHT address-lookup wired")
}

async fn a_joiner_with_the_first_relay_out(outage: Outage) {
    let _serial = SERIAL.lock().await;
    habilis_network_test_tracing::clear_captured_logs();
    allow_relay_warnings(outage);
    if matches!(outage, Outage::Full) {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
    }
    let Formed {
        state,
        _second_server,
        _third_server,
        creator,
        early,
        mesh,
        creator_id,
    } = form_on_the_first_relay(outage).await;
    let _first_server = take_out(state).await;

    let deadline = if matches!(outage, Outage::Down) {
        DOWN_LINK_DEADLINE
    } else {
        LINK_DEADLINE
    };
    let mut most_beacons = 0;
    let started = Instant::now();
    let late = Member::join_mesh("late", &mesh).await;
    let members = [&creator, &early, &late];
    let linked = wait_for_roster(&members, 3, started, deadline, &mut most_beacons).await;
    let took = started.elapsed();
    let moved = habilis_network_test_tracing::captured_logs().contains("beacon moves to");
    println!("{outage:?}: linked: {linked} after {took:?}, beacon moved by then: {moved}");

    time::sleep(QUIET).await;
    let beacons = beacons_up();
    let rosters = (
        creator.roster_size().await,
        early.roster_size().await,
        late.roster_size().await,
    );
    let other_lookup = another_lookup_ran();
    println!(
        "{outage:?}: rosters {rosters:?}, beacons up {beacons}, most on the way {most_beacons}"
    );
    if let Ok(path) = env::var("HABILIS_TEST_LOG_DUMP") {
        let ids = format!(
            "creator={creator_id} early={} late={}\n",
            early.short_id(),
            late.short_id()
        );
        let text = format!("{ids}{}", habilis_network_test_tracing::captured_logs());
        fs::write(path, text).expect("write the log");
    }
    let _ = late.membership.node.leave().await;
    let _ = early.membership.node.leave().await;
    let _ = creator.membership.node.leave().await;

    assert!(!other_lookup, "a lookup other than the relay one ran");
    assert!(
        linked,
        "no roster of 3 after {deadline:?}: creator, early, late see {rosters:?}"
    );
    if matches!(outage, Outage::Down) {
        assert!(!moved, "the beacon moved before the joiner linked");
    }
    assert_eq!(beacons, 1, "1 member holds the rendezvous");
}

fn run(outage: Outage) {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::beacon=debug,habilis_network::lookup=debug",
    );
    habilis_network_test_tracing::run_multi_thread(
        guard,
        4,
        a_joiner_with_the_first_relay_out(outage),
    );
}

/// **A joiner that the first relay refuses links in a short time.** The relay is full.
#[test]
fn a_joiner_links_at_once_when_the_first_relay_is_full() {
    run(Outage::Full);
}

/// **A joiner whose connection to the first relay is refused links in a short time.** The members
/// keep the connections that they have to it.
#[test]
fn a_joiner_links_at_once_when_the_first_relay_is_refused() {
    run(Outage::Refused);
}

/// **A joiner that gets no answer from the first relay links in a short time.** The members keep
/// the connections that they have to it.
#[test]
fn a_joiner_links_at_once_when_the_first_relay_is_silent() {
    run(Outage::Silent);
}

/// **A joiner that starts when the first relay stops links before the beacon moves.**
#[test]
fn a_joiner_links_at_once_when_the_first_relay_is_down() {
    run(Outage::Down);
}
