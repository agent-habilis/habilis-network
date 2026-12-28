//! The doors on local test relays: a raw client knocks, as a joiner does.

use std::future;
use std::net::{Ipv4Addr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt as _};
use iroh::endpoint::Connection;
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayUrl, SecretKey};
use iroh_gossip::proto::TopicId;
use iroh_relay::server::{Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig};
use tokio::sync::{mpsc, oneshot};
use tokio::{runtime, time};

use super::claim::{claim, claim_again};
use super::knock::{DOOR_ALPN, DoorAnswer, HolderRoom, Knock, Lane};
use super::{DoorPlan, Doors, Rendezvous, RendezvousParams, RungWatch};
use crate::lookup::{
    self, EndpointRole, RungChange, RungDecision, TransportHandles, TransportOpts,
};
use crate::protocol::crypto::Seed;
use crate::protocol::meshes::{LookupOpts, Mesh, MeshConfig, MeshName, RelayChoice};
use crate::transport::{BeaconBegun, PayloadPath};
use crate::util::tuning::{DOOR_KNOCK, DOOR_MAX_CONNECTIONS};
use crate::{daemon, testing};

/// How long a door may take to open and to answer its first knock.
pub(crate) const OPENS: Duration = Duration::from_secs(20);

/// How long a second close would take to show.
const QUIET: Duration = Duration::from_millis(500);

/// How long a knock at a door that is up may take.
pub(crate) const ANSWERS: Duration = Duration::from_secs(5);

/// How long a knock waits before the test reads that no door is there.
const SILENT: Duration = Duration::from_secs(2);

pub(crate) async fn relays(count: usize) -> (Vec<RelayUrl>, Vec<Server>) {
    let mut urls = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..count {
        let (url, server) = lookup::test_relay::spawn_plain()
            .await
            .expect("local relay");
        urls.push(url);
        servers.push(server);
    }
    (urls, servers)
}

pub(crate) fn mesh_with(relays: &[RelayUrl]) -> Mesh {
    let lookups = LookupOpts::new(RelayChoice::Custom(relays.to_vec()));
    let transport = MeshConfig::default_transport(&lookups);
    let config = MeshConfig::new(lookups, None, None, transport);
    let name = MeshName::try_new("doors").expect("a literal mesh name");
    Mesh::try_new(Seed::new([7; 32]), name, config).expect("an open mesh")
}

/// A node with no IP transport on `relay`, as a joiner that knocks. It knows the relays of its mesh,
/// `list`.
pub(crate) async fn client(relay: &RelayUrl, list: &[RelayUrl]) -> Endpoint {
    endpoint_on(relay, list, EndpointRole::Dialer).await
}

/// An endpoint with `role`, no IP transport and 1 relay, in a mesh with the relays `list`.
async fn endpoint_on(relay: &RelayUrl, list: &[RelayUrl], role: EndpointRole) -> Endpoint {
    let lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
    let options = TransportOpts {
        udp: false,
        webrtc: false,
        ..TransportOpts::default()
    };
    let transports = TransportHandles {
        role,
        options,
        mesh_relays: Some(RelayChoice::Custom(list.to_vec())),
        ..TransportHandles::default()
    };
    lookup::build_endpoint(&lookups, None, None, Vec::new(), transports)
        .await
        .expect("the client binds")
}

pub(crate) fn door_of(mesh: &Mesh, relay: &RelayUrl) -> EndpointAddr {
    EndpointAddr::new(mesh.door_secret(relay).public()).with_relay_url(relay.clone())
}

pub(crate) async fn connect(
    client: &Endpoint,
    door: EndpointAddr,
    within: Duration,
) -> Option<Connection> {
    time::timeout(within, client.connect(door, DOOR_ALPN))
        .await
        .ok()?
        .ok()
}

/// Send `request` on 1 stream and read the answer. `None` when the door gives no whole id.
async fn ask(connection: &Connection, request: &[u8]) -> Option<EndpointId> {
    answer_to(connection, request)
        .await
        .map(|answer| answer.holder)
}

/// As [`ask`], with the whole answer.
async fn answer_to(connection: &Connection, request: &[u8]) -> Option<DoorAnswer> {
    let (mut send, mut recv) = connection.open_bi().await.ok()?;
    send.write_all(request).await.ok()?;
    send.finish().ok()?;
    let frame = recv.read_to_end(DoorAnswer::FRAME_LEN).await.ok()?;
    DoorAnswer::of_frame(&frame)
}

pub(crate) async fn knock(
    client: &Endpoint,
    door: EndpointAddr,
    within: Duration,
) -> Option<EndpointId> {
    let connection = connect(client, door, within).await?;
    let holder = time::timeout(within, ask(&connection, &Lane::AsItIs.frame()))
        .await
        .ok()?;
    connection.close(0u32.into(), b"knock");
    holder
}

/// A beacon that holds nothing but the doors of `mesh` for `holder`.
async fn holder_of_doors(
    mesh: &Mesh,
    holder: EndpointId,
    knocks: mpsc::Sender<Knock>,
) -> Rendezvous {
    holder_with_plan(&DoorPlan::of(mesh, knocks), holder).await
}

/// As [`holder_of_doors`], with a plan that the test keeps, to take from its limits as the loop
/// does when a dial starts.
pub(crate) async fn holder_with_plan(plan: &DoorPlan, holder: EndpointId) -> Rendezvous {
    let endpoint = lookup::build_endpoint(
        &LookupOpts::loopback(),
        None,
        None,
        Vec::new(),
        TransportHandles::default(),
    )
    .await
    .expect("loopback endpoint");
    let mut beacon = Rendezvous::for_test(endpoint);
    beacon.doors = plan.clone().open(holder, TransportOpts::default());
    beacon
}

fn member() -> EndpointId {
    SecretKey::generate().public()
}

fn run(body: impl Future<Output = ()>) {
    let guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::run_multi_thread(guard, 4, body);
}

#[test]
fn a_mesh_with_no_list_of_2_relays_has_no_door() {
    run(async {
        let (urls, _servers) = relays(3).await;
        let (knocks, _queue) = mpsc::channel(1);
        let sites = |mesh: &Mesh| DoorPlan::of(mesh, knocks.clone()).sites().len();

        assert_eq!(sites(&mesh_with(&urls)), 3, "1 door for each relay");
        assert_eq!(sites(&mesh_with(&urls[..1])), 0, "1 relay");
        let name = MeshName::try_new("doors").expect("a literal mesh name");
        let loopback = Mesh::try_new(Seed::new([7; 32]), name, MeshConfig::loopback())
            .expect("a loopback mesh");
        assert_eq!(sites(&loopback), 0, "the port ladder");
    });
}

#[test]
fn a_knock_on_each_door_names_the_holder() {
    run(async {
        let (urls, _servers) = relays(3).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, mut queue) = mpsc::channel(8);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;

        for url in &urls {
            let joiner = client(url, &urls).await;
            let answer = knock(&joiner, door_of(&mesh, url), OPENS).await;
            assert_eq!(answer, Some(holder), "the door on {url}");
            let heard = queue.recv().await.expect("the knock reaches the queue");
            assert_eq!(
                heard,
                Knock {
                    joiner: joiner.id(),
                    lane: Lane::AsItIs,
                    relay: url.clone(),
                },
                "the knock on {url}"
            );
            joiner.close().await;
        }
        beacon.shed_and_wait().await;
    });
}

/// A node dials only the relays of the list of its mesh, and the doors of a mesh are on the relays of
/// the same list. So a knock on a door of another relay goes nowhere.
#[test]
fn a_door_on_a_relay_that_is_not_on_the_list_of_the_joiner_hears_no_knock() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, _queue) = mpsc::channel(32);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;
        let door = door_of(&mesh, &urls[1]);
        let joiner = client(&urls[0], &urls).await;
        let other = client(&urls[0], &urls[..1]).await;

        let heard = knock(&joiner, door.clone(), OPENS).await;
        assert_eq!(heard, Some(holder), "both relays are on its list");
        let unheard = knock(&other, door, SILENT).await;
        assert_eq!(unheard, None, "the relay of the door is not on its list");

        joiner.close().await;
        other.close().await;
        let _ = beacon.shed_then().await;
    });
}

#[test]
fn a_door_answers_with_the_room_of_the_time_of_the_answer() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let (knocks, _queue) = mpsc::channel(8);
        let plan = DoorPlan::of(&mesh, knocks);
        let beacon = holder_with_plan(&plan, member()).await;
        let joiner = client(&urls[0], &urls).await;

        for room in [HolderRoom::Full, HolderRoom::Free] {
            plan.note_room(room);
            let connection = connect(&joiner, door_of(&mesh, &urls[0]), OPENS)
                .await
                .expect("the door opens");
            let answer = answer_to(&connection, &Lane::AsItIs.frame()).await;
            connection.close(0u32.into(), b"knock");

            assert_eq!(answer.map(|answer| answer.room), Some(room), "{room:?}");
        }
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

#[test]
fn a_knock_that_is_not_1_known_byte_gets_no_answer() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, mut queue) = mpsc::channel(8);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;
        let joiner = client(&urls[0], &urls).await;
        let door = door_of(&mesh, &urls[0]);
        let first = knock(&joiner, door.clone(), OPENS).await;
        assert_eq!(first, Some(holder), "the door is up");
        queue.recv().await.expect("the first knock");

        for request in [&[][..], &[2], &[0, 0]] {
            let connection = connect(&joiner, door.clone(), ANSWERS)
                .await
                .expect("the door takes the connection");
            assert_eq!(ask(&connection, request).await, None, "{request:?}");
        }
        assert!(queue.try_recv().is_err(), "none of them is a knock");
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

#[test]
fn a_door_serves_16_connections_at_once() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, _queue) = mpsc::channel(32);
        // No connection ends by its age while a loaded host sets up the 16.
        let plan = DoorPlan::of(&mesh, knocks).with_lifetime(Duration::from_secs(600));
        let beacon = holder_with_plan(&plan, holder).await;
        let joiner = client(&urls[0], &urls).await;
        let door = door_of(&mesh, &urls[0]);
        let first = knock(&joiner, door.clone(), OPENS).await;
        assert_eq!(first, Some(holder), "the door is up");

        // The door counts a connection once the handshake has ended at its end, and those ends
        // come in any order: the one that it closes is any of the 17.
        let mut held = Vec::new();
        for _ in 0..=DOOR_MAX_CONNECTIONS {
            held.push(
                connect(&joiner, door.clone(), ANSWERS)
                    .await
                    .expect("the handshake ends before the door counts"),
            );
        }
        let mut closing: FuturesUnordered<_> = held.iter().map(Connection::closed).collect();
        time::timeout(ANSWERS, closing.next())
            .await
            .expect("the door closes 1 of the 17");
        let second = time::timeout(QUIET, closing.next()).await;
        assert!(second.is_err(), "the door closed a second one");
        drop(closing);
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

#[test]
fn a_door_closes_an_idle_connection_after_3_s() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, _queue) = mpsc::channel(8);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;
        let joiner = client(&urls[0], &urls).await;
        let door = door_of(&mesh, &urls[0]);
        let first = knock(&joiner, door.clone(), OPENS).await;
        assert_eq!(first, Some(holder), "the door is up");

        // The door counts from its end of the handshake, which comes after this.
        let started = time::Instant::now();
        let idle = connect(&joiner, door.clone(), ANSWERS)
            .await
            .expect("under the cap");
        time::timeout(DOOR_KNOCK * 2, idle.closed())
            .await
            .expect("an idle knock is closed");

        assert!(started.elapsed() >= DOOR_KNOCK, "{:?}", started.elapsed());
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

#[test]
fn the_limits_hold_over_all_doors_and_each_knock_is_answered() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, mut queue) = mpsc::channel(32);
        let plan = DoorPlan::of(&mesh, knocks);
        let beacon = holder_with_plan(&plan, holder).await;
        let first = client(&urls[0], &urls).await;

        let answer = knock(&first, door_of(&mesh, &urls[0]), OPENS).await;
        assert_eq!(answer, Some(holder), "answered on the first door");
        let queued = queue.recv().await.expect("the first knock of the joiner");
        plan.take(queued.joiner);
        for url in &urls {
            let again = knock(&first, door_of(&mesh, url), ANSWERS).await;
            assert_eq!(again, Some(holder), "answered on {url}");
        }
        assert!(queue.try_recv().is_err(), "1 knock in its cooldown");

        // With the whole budget taken, a new joiner is answered and leads to no dial.
        plan.spend_budget();
        let late = client(&urls[0], &urls).await;
        let named = knock(&late, door_of(&mesh, &urls[1]), ANSWERS).await;
        assert_eq!(named, Some(holder), "answered past the budget too");
        // A knock is queued before its answer is written.
        assert!(queue.try_recv().is_err(), "no budget for its dial");
        late.close().await;
        first.close().await;
        beacon.shed_and_wait().await;
    });
}

#[test]
fn a_knock_that_a_full_queue_drops_starts_no_cooldown() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, mut queue) = mpsc::channel(1);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;
        let door = door_of(&mesh, &urls[0]);
        let (first, second) = (client(&urls[0], &urls).await, client(&urls[0], &urls).await);
        for joiner in [&first, &second] {
            let answer = knock(joiner, door.clone(), OPENS).await;
            assert_eq!(answer, Some(holder), "answered with the queue full too");
        }
        let queued = queue.recv().await.expect("the first knock");
        assert_eq!(queued.joiner, first.id(), "the queue had room for 1");
        assert!(queue.try_recv().is_err(), "the second was dropped");

        let again = knock(&second, door, ANSWERS).await;

        assert_eq!(again, Some(holder), "answered again");
        let passed = queue.recv().await.expect("the second knock passes now");
        assert_eq!(passed.joiner, second.id(), "with no cooldown to wait out");
        first.close().await;
        second.close().await;
        beacon.shed_and_wait().await;
    });
}

/// The access rule of a relay that can be full: then it refuses each new client.
#[derive(Debug)]
struct Gate {
    /// The test sets it and the relay reads it.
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

/// A relay on the loopback port `port`, full while the flag is set.
async fn relay_on(port: u16, full: &Arc<AtomicBool>) -> Server {
    let mut relay = RelayConfig::new((Ipv4Addr::LOCALHOST, port));
    // The relay config takes a shared access rule.
    relay.access = Arc::new(Gate {
        full: Arc::clone(full),
    });
    let mut config = ServerConfig::default();
    config.relay = Some(relay);
    config.quic = None;
    Server::spawn(config).await.expect("local relay")
}

fn url_on(port: u16) -> RelayUrl {
    format!("http://127.0.0.1:{port}/")
        .parse()
        .expect("a literal http URL parses")
}

/// How long a door may take to come up once its relay takes it. iroh tries the relay again with a
/// growing wait.
const COMES_UP: Duration = Duration::from_secs(60);

/// Knock until the door answers, or `within` passes.
async fn knock_until_up(
    client: &Endpoint,
    door: &EndpointAddr,
    within: Duration,
) -> Option<EndpointId> {
    let started = time::Instant::now();
    while started.elapsed() < within {
        if let Some(holder) = knock(client, door.clone(), SILENT).await {
            return Some(holder);
        }
    }
    None
}

#[test]
fn a_door_whose_relay_is_down_comes_up_when_the_relay_does() {
    run(async {
        habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Failed to connect to relay server",
        );
        habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
        let port = {
            let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
            reserved.local_addr().expect("the bound address").port()
        };
        let (mut urls, _servers) = relays(1).await;
        urls.push(url_on(port));
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, _queue) = mpsc::channel(32);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;
        // Long enough for the door to have been refused by the port that nothing listens on.
        time::sleep(Duration::from_secs(5)).await;

        // The gate of this relay shares it.
        let open = Arc::new(AtomicBool::new(false));
        let _server = relay_on(port, &open).await;
        let joiner = client(&urls[1], &urls).await;
        let answer = knock_until_up(&joiner, &door_of(&mesh, &urls[1]), COMES_UP).await;

        assert_eq!(answer, Some(holder), "the door came up");
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

#[test]
fn a_door_that_a_full_relay_refuses_comes_up_when_it_has_room() {
    run(async {
        habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Failed to connect to relay server",
        );
        habilis_network_test_tracing::allow_warn("iroh_relay::server::http_server", "relay full");
        habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
        // The relay reads the flag that the test clears.
        let full = Arc::new(AtomicBool::new(true));
        let port = {
            let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
            reserved.local_addr().expect("the bound address").port()
        };
        let _server = relay_on(port, &full).await;
        let (mut urls, _servers) = relays(1).await;
        urls.push(url_on(port));
        let mesh = mesh_with(&urls);
        let holder = member();
        let (knocks, _queue) = mpsc::channel(32);
        let beacon = holder_of_doors(&mesh, holder, knocks).await;
        // Long enough for the relay to have refused the door.
        time::sleep(Duration::from_secs(5)).await;

        full.store(false, Ordering::SeqCst);
        let joiner = client(&urls[1], &urls).await;
        let answer = knock_until_up(&joiner, &door_of(&mesh, &urls[1]), COMES_UP).await;

        assert_eq!(answer, Some(holder), "the door came up");
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

/// Which way a beacon goes.
#[derive(Debug, Clone, Copy)]
enum Close {
    /// A shed, as a yield to a rival and a move to another relay do.
    Shed,
    /// The end of the run.
    Exit,
    /// A drop with no release, as an abort of the daemon leaves it.
    Drop,
}

#[test]
fn each_way_a_beacon_goes_leaves_no_door() {
    run(async {
        for close in [Close::Shed, Close::Exit, Close::Drop] {
            let (urls, _servers) = relays(2).await;
            let mesh = mesh_with(&urls);
            let holder = member();
            let (knocks, _queue) = mpsc::channel(32);
            let beacon = holder_of_doors(&mesh, holder, knocks).await;
            let joiner = client(&urls[0], &urls).await;
            for url in &urls {
                let answer = knock(&joiner, door_of(&mesh, url), OPENS).await;
                assert_eq!(answer, Some(holder), "{close:?}: up on {url}");
            }

            match close {
                Close::Shed => {
                    beacon.shed_then().await.expect("the close ends");
                    // The doors close beside that event, and may still be at it.
                    time::sleep(SILENT).await;
                }
                Close::Exit => beacon.shed_and_wait().await,
                Close::Drop => {
                    drop(beacon);
                    time::sleep(SILENT).await;
                }
            }

            for url in &urls {
                let answer = knock(&joiner, door_of(&mesh, url), SILENT).await;
                assert_eq!(answer, None, "{close:?}: no door on {url}");
            }
            joiner.close().await;
        }
    });
}

fn params(mesh: &Mesh, knocks: mpsc::Sender<Knock>) -> RendezvousParams {
    let secret = SecretKey::generate();
    let id = secret.public();
    RendezvousParams {
        doors: DoorPlan::of(mesh, knocks),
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

#[test]
fn a_claim_again_keeps_the_doors_open() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let (knocks, _queue) = mpsc::channel(32);
        let params = params(&mesh, knocks);
        let peer = client(&urls[0], &urls).await;
        let book = lookup::AddressBook::default();
        let mut slot = None;
        assert!(claim(&params, &peer, &book, &mut slot).await, "the claim");
        let joiner = client(&urls[0], &urls).await;
        let door = door_of(&mesh, &urls[0]);
        let first = knock(&joiner, door.clone(), OPENS).await;
        assert_eq!(first, Some(peer.id()), "the door is up");
        // A door that closed and opened again would have closed this one.
        let held = connect(&joiner, door.clone(), ANSWERS)
            .await
            .expect("a connection that the door holds");

        let mut closing: Option<oneshot::Receiver<()>> = None;
        claim_again(
            &params,
            &peer,
            &book,
            &mut slot,
            &mut RungWatch::detached(),
            &mut closing,
        )
        .await;
        closing
            .expect("the old beacon closes")
            .await
            .expect("the close ends");

        assert!(held.close_reason().is_none(), "the door was not reopened");
        let again = knock(&joiner, door, ANSWERS).await;
        assert_eq!(again, Some(peer.id()), "the door answers after the rebind");
        joiner.close().await;
        slot.expect("the new beacon").shed_and_wait().await;
        peer.close().await;
    });
}

/// **A door that closes slowly does not delay the event of the shed.** The id of the beacon is
/// free without its doors, and the next probe of it waits for that event.
#[test]
fn a_slow_door_does_not_delay_the_close_of_the_beacon() {
    run(async {
        let slow = Duration::from_secs(3);
        let (urls, _servers) = relays(2).await;
        let (knocks, _queue) = mpsc::channel(1);
        let mut beacon = holder_of_doors(&mesh_with(&urls[..1]), member(), knocks).await;
        beacon.doors = Some(Doors::that_close_slowly(slow));
        let started = time::Instant::now();

        beacon.shed_then().await.expect("the close ends");

        assert!(
            started.elapsed() < slow / 2,
            "the event waited for the doors: {:?}",
            started.elapsed()
        );
    });
}

/// **The close of the doors can still be waited for**, as the end of the run does.
#[test]
fn the_close_of_the_doors_resolves_when_they_are_closed() {
    run(async {
        let slow = Duration::from_secs(1);
        let (knocks, _queue) = mpsc::channel(1);
        let (urls, _servers) = relays(1).await;
        let mut beacon = holder_of_doors(&mesh_with(&urls), member(), knocks).await;
        beacon.doors = Some(Doors::that_close_slowly(slow));
        let started = time::Instant::now();

        let closed = beacon.close_doors_beside().expect("there are doors");
        closed.await.expect("the close ends");

        assert!(
            started.elapsed() >= slow,
            "it resolved before the doors closed"
        );
        beacon.shed_and_wait().await;
    });
}

/// **After a rehome the new doors answer.** For a moment 2 endpoints with 1 door id are on a relay,
/// the relay tells the older one, and iroh warns of it: allowed here only.
#[test]
fn the_new_doors_answer_after_a_rehome() {
    run(async {
        habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Relay server reports problem",
        );
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let (knocks, _queue) = mpsc::channel(32);
        let mut params = params(&mesh, knocks);
        params.bootstrap_relay = Some(urls[0].clone());
        let peer = client(&urls[0], &urls).await;
        let book = lookup::AddressBook::default();
        let mut slot = None;
        assert!(claim(&params, &peer, &book, &mut slot).await, "the claim");
        let joiner = client(&urls[0], &urls).await;
        for url in &urls {
            let answer = knock(&joiner, door_of(&mesh, url), OPENS).await;
            assert_eq!(answer, Some(peer.id()), "up on {url} before the rehome");
        }

        let mut state = testing::fresh_state();
        let decision = RungDecision {
            from: None,
            rung: Some(urls[1].clone()),
            change: RungChange::Rehome,
        };
        daemon::apply_rung_change(&mut state, &mut params, &mut slot, decision);
        assert!(slot.is_none(), "the rehome shed the beacon");
        assert!(
            claim(&params, &peer, &book, &mut slot).await,
            "the next claim"
        );

        for url in &urls {
            let answer = knock(&joiner, door_of(&mesh, url), OPENS).await;
            assert_eq!(answer, Some(peer.id()), "up on {url} after the rehome");
        }
        assert_eq!(params.doors.opened(), 2, "a new set was opened");
        joiner.close().await;
        slot.expect("the new beacon").shed_and_wait().await;
        peer.close().await;
    });
}

/// **A client that sends more than a knock cannot push it.** A door takes 1 stream, a window of
/// about 1 `KiB` and no datagram.
#[test]
fn a_door_takes_no_more_than_a_knock() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let (knocks, _queue) = mpsc::channel(32);
        let beacon = holder_of_doors(&mesh, member(), knocks).await;
        let joiner = client(&urls[0], &urls).await;
        let up = knock(&joiner, door_of(&mesh, &urls[0]), OPENS).await;
        assert!(up.is_some(), "the door is up");
        let connection = connect(&joiner, door_of(&mesh, &urls[0]), ANSWERS)
            .await
            .expect("a connection");

        assert_eq!(connection.max_datagram_size(), None, "no datagram");
        // Short: the door closes the connection when the time of a knock is over.
        let soon = Duration::from_millis(500);
        let (mut send, _recv) = connection.open_bi().await.expect("the 1 stream");
        let another = time::timeout(soon, connection.open_bi()).await;
        assert!(another.is_err(), "no second stream: {another:?}");
        let uni = time::timeout(soon, connection.open_uni()).await;
        assert!(uni.is_err(), "no unidirectional stream: {uni:?}");
        let flood = vec![0u8; 1 << 20];
        let flooded = time::timeout(ANSWERS, send.write_all(&flood)).await;
        assert!(!matches!(flooded, Ok(Ok(()))), "the door took 1 MiB");

        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

/// **The cap of attempts refuses before the handshake**, and a place comes back when its
/// connection ends.
#[test]
fn a_door_refuses_an_attempt_above_its_cap() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let (knocks, _queue) = mpsc::channel(32);
        let mut params = params(&mesh, knocks);
        params.doors = params.doors.with_pending(1);
        let peer = client(&urls[0], &urls).await;
        let book = lookup::AddressBook::default();
        let mut slot = None;
        assert!(claim(&params, &peer, &book, &mut slot).await, "the claim");
        let joiner = client(&urls[0], &urls).await;
        let other = client(&urls[0], &urls).await;
        let door = door_of(&mesh, &urls[0]);
        assert!(knock(&joiner, door.clone(), OPENS).await.is_some(), "up");
        time::sleep(SILENT).await;

        let held = connect(&joiner, door.clone(), ANSWERS)
            .await
            .expect("the 1 place");
        let refused = connect(&other, door.clone(), ANSWERS).await;
        assert!(refused.is_none(), "an attempt above the cap");
        held.close(0u32.into(), b"done");
        time::sleep(SILENT).await;
        let answer = knock(&other, door, ANSWERS).await;

        assert_eq!(answer, Some(peer.id()), "the place came back");
        joiner.close().await;
        other.close().await;
        slot.expect("the beacon").shed_and_wait().await;
        peer.close().await;
    });
}

/// **After the answer the door waits about 1 s for the close of the joiner**, not the rest of the
/// time of a knock.
#[test]
fn a_door_does_not_wait_long_for_the_close_of_the_joiner() {
    run(async {
        let (urls, _servers) = relays(2).await;
        let mesh = mesh_with(&urls);
        let (knocks, _queue) = mpsc::channel(32);
        let beacon = holder_of_doors(&mesh, member(), knocks).await;
        let joiner = client(&urls[0], &urls).await;
        let up = knock(&joiner, door_of(&mesh, &urls[0]), OPENS).await;
        assert!(up.is_some(), "the door is up");
        let connection = connect(&joiner, door_of(&mesh, &urls[0]), ANSWERS)
            .await
            .expect("a connection");
        let started = time::Instant::now();

        let answer = ask(&connection, &Lane::AsItIs.frame()).await;
        assert!(answer.is_some(), "the door answers");
        connection.closed().await;

        assert!(
            started.elapsed() < DOOR_KNOCK.saturating_sub(Duration::from_millis(500)),
            "the door held the connection: {:?}",
            started.elapsed()
        );
        joiner.close().await;
        beacon.shed_and_wait().await;
    });
}

/// **A door makes no captive portal check**, which is an HTTP request of its own.
#[cfg(feature = "multihop")]
#[test]
fn a_door_makes_no_portal_check() {
    let _guard = habilis_network_test_tracing::init();
    // 1 thread, so that the capture of this thread sees the tasks of the endpoint.
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let (capture, _capturing) = testing::LogCapture::start(tracing::Level::TRACE);
    runtime.block_on(async {
        let (urls, _servers) = relays(1).await;
        let endpoint = endpoint_on(&urls[0], &urls, EndpointRole::Door).await;
        time::timeout(OPENS, endpoint.online())
            .await
            .expect("the endpoint reaches its relay");
        // The check starts a moment after the report does.
        time::sleep(Duration::from_secs(2)).await;

        let logs = capture.text();
        assert!(logs.contains("reportgen"), "a report was made");
        assert!(!logs.contains("check started after"), "a portal check ran");
        endpoint.close().await;
    });
}

/// **2 spellings of 1 relay give 1 door.**
#[test]
fn two_spellings_of_1_relay_give_1_door() {
    run(async {
        let url = |text: &str| -> RelayUrl { text.parse().expect("a literal URL") };
        let list = [
            url("https://a.example/"),
            url("https://a.example.:443/"),
            url("https://b.example/"),
        ];
        let (knocks, _queue) = mpsc::channel(1);

        let plan = DoorPlan::of(&mesh_with(&list), knocks);

        assert_eq!(plan.sites().len(), 2, "{:?}", plan.sites());
    });
}
