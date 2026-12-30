//! Fixtures every unit-test module in this crate was writing for itself.
//!
//! `fresh_state` in particular was copy-pasted into six modules, which is what
//! made [`StateInit`] painful to extend: one new field meant editing six test
//! modules that had no reason to know about it. One home instead.

use crate::transport::{self, webrtc};
use iroh::protocol::{ProtocolHandler, RouterBuilder};
use iroh_gossip::Gossip;
use std::array;
#[cfg(feature = "host")]
use std::net;
use std::time::Duration;
#[cfg(feature = "host")]
use tokio::runtime;
use tokio::time;
mod lane_node;
mod log_capture;
mod wire_counter;

use std::collections::HashSet;
use std::fs::{self, File, TryLockError};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::{env, io, process};

use iroh::{EndpointAddr, EndpointId, RelayUrl, SecretKey, TransportAddr};
use iroh_gossip::{DeliveryScope, Message};
use sha2::{Digest as _, Sha256};

use crate::daemon::state::{
    EventLoopState, FrameOverheads, MeshChunks, MeshSecrets, RunKeys, StateInit,
};
use crate::protocol::identity::Identity;
use crate::protocol::meshes::RelayChoice;
use crate::protocol::{AuthorKey, Channel, MeshId, Nickname, SymmetricKey, peer_addr_error};
use crate::transport::Sessions;
use crate::util::clock::Instant;
use crate::util::tuning;

use crate::lookup::AddressBook;

#[cfg(feature = "host")]
pub(crate) use lane_node::LaneNode;
#[cfg(feature = "multihop")]
pub(crate) use log_capture::LogCapture;
pub(crate) use wire_counter::{FrameClass, WireCounter};

/// The join of a test state lies this far back, so a frame that a test builds before its state is from after it.
pub(crate) const TEST_JOIN_AGE: Duration = Duration::from_secs(10);

/// Stops `gossip`, and returns when `sender` refuses a request.
///
/// `Gossip::shutdown` answers before the actor drops the receiver of the sender. On a runtime with more
/// than one worker, a request in that moment is still taken, and nobody reads it.
/// Call it with a running clock: under a paused clock, its limit can pass before the actor stops.
pub(crate) async fn stop_gossip(gossip: &Gossip, sender: &transport::MeshSender) {
    gossip.shutdown().await.expect("the gossip actor stops");
    let refused = async {
        while sender.join_peers(Vec::new()).await.is_ok() {
            time::sleep(Duration::from_millis(1)).await;
        }
    };
    time::timeout(Duration::from_secs(10), refused)
        .await
        .expect("a stopped gossip refuses a request");
}

/// A bare state with a fresh identity: no state file, no secrets, no per-peer
/// gate. The starting point for a test that only cares about one field.
pub(crate) fn fresh_state() -> EventLoopState {
    fresh_state_with_book(AddressBook::default())
}

/// [`fresh_state`] with the given address book.
pub(crate) fn fresh_state_with_book(address_book: AddressBook) -> EventLoopState {
    fresh_state_that_waits_with_book(address_book)
}

/// [`fresh_state`] for a node with no member key: a client that proves no nickname, which answers
/// no proof request.
pub(crate) fn fresh_state_without_member_key() -> EventLoopState {
    fresh_state_that_waits_with_book_and_member(
        AddressBook::default(),
        false,
        MeshSecrets::default(),
    )
}

/// [`fresh_state`] for a mesh with a password, whose mesh key is `key`.
pub(crate) fn fresh_state_with_mesh_key(key: SymmetricKey) -> EventLoopState {
    let secrets = MeshSecrets {
        password: None,
        key: Some(key),
    };
    fresh_state_that_waits_with_book_and_member(AddressBook::default(), true, secrets)
}

fn fresh_state_that_waits_with_book(address_book: AddressBook) -> EventLoopState {
    fresh_state_that_waits_with_book_and_member(address_book, true, MeshSecrets::default())
}

fn fresh_state_that_waits_with_book_and_member(
    address_book: AddressBook,
    member_key: bool,
    secrets: MeshSecrets,
) -> EventLoopState {
    let mut state: EventLoopState = EventLoopState::new(
        StateInit {
            #[cfg(feature = "host")]
            state_file: None,
            chunks: MeshChunks::open(None).expect("a store in memory"),
            overheads: FrameOverheads {
                state: habilis_network_doc::frame_overhead(
                    Channel::State,
                    &MeshId::from("test"),
                    &Nickname::from("test"),
                ),
                meta: habilis_network_doc::frame_overhead(
                    Channel::Meta,
                    &MeshId::from("test"),
                    &Nickname::from("test"),
                ),
                page: habilis_network_doc::page_frame_overhead(
                    &MeshId::from("test"),
                    &Nickname::from("test"),
                ),
                worst_page: habilis_network_doc::page_frame_overhead(
                    &MeshId::from("test"),
                    &Nickname::from("😀".repeat(32).as_str()),
                ),
            },
            // the keys are shared with the loop and its handlers, which hold clones
            keys: RunKeys {
                // shared with the loop and its handlers, which hold clones
                session: Arc::new(Identity::generate()),
                // shared with the loop and its handlers, which hold clones
                member: member_key.then(|| Arc::new(Identity::generate())),
                run: 1,
                key_lock: None,
                keys_state: None,
            },
            secrets,
            webrtc_admission: transport::SignalAdmission::new(tuning::MAX_CONNECTIONS),
            address_book,
            webrtc_ice: transport::IceProfile::default(),
        },
        Instant::now(),
    );
    state.joined_at = state.joined_at - TEST_JOIN_AGE;
    state
}

/// An address of `endpoint` with 1 IP address, 1 relay and 1 custom address for each number.
pub(crate) fn addresses_of_each_kind(endpoint: EndpointId, numbers: Range<u16>) -> EndpointAddr {
    let addresses = numbers.flat_map(|number| {
        let at = net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, number));
        let relay = format!("https://relay{number}.example");
        [
            TransportAddr::Ip(at),
            TransportAddr::Relay(relay.parse().expect("a relay url")),
            TransportAddr::Custom((7_u64, &number.to_be_bytes()[..]).into()),
        ]
    });
    EndpointAddr::from_parts(endpoint, addresses)
}

/// The key of the endpoint [`endpoint_id`] of `seed`.
pub(crate) fn endpoint_key(seed: u8) -> SecretKey {
    SecretKey::from_bytes(&[seed; 32])
}

/// New keys in the order of their endpoint ids. A test gives each end of a pair its key, so the end that it looks at
/// has the lower or the higher id in each run.
pub(crate) fn keys_in_order<const N: usize>() -> [SecretKey; N] {
    let mut keys = array::from_fn(|_| SecretKey::generate());
    keys.sort_unstable_by_key(SecretKey::public);
    keys
}

/// The JSON body of the `PeerInfo` that `signer` signs for its endpoint at `address`: with the proof of
/// `endpoint_key`, a seal key and the number 1. A receiver refuses a body that has not all of them.
pub(crate) fn peer_info_json(
    mesh: &MeshId,
    endpoint_key: &SecretKey,
    address: &EndpointAddr,
    signer: &Identity,
) -> serde_json::Value {
    let mut json = address_json_with_seal(address);
    let proof = transport::proven_endpoints::sign(endpoint_key, mesh, &signer.author_key());
    json["proof"] = serde_json::Value::String(proof);
    json
}

/// The JSON body of a `PeerInfo` for `address`, with a seal key, the number 1 and no proof.
pub(crate) fn address_json_with_seal(address: &EndpointAddr) -> serde_json::Value {
    let mut json = peer_addr_error::endpoint_addr_to_json(address);
    let seal = x25519_dalek::PublicKey::from([9u8; 32]);
    json["seal"] = serde_json::Value::String(bs58::encode(seal.as_bytes()).into_string());
    json["number"] = serde_json::Value::from(1);
    json
}

/// A nickname, panicking on an invalid one — a test fixture, so a bad literal
/// should fail loudly at the assertion rather than be handled.
pub(crate) fn nick(name: &str) -> Nickname {
    Nickname::try_new(name).expect("valid test nickname")
}

/// The author key that the roster fixtures give to `nickname`: the same text always gives the
/// same key, and two texts give two keys. The key is the SHA-256 of the whole text, so a nickname
/// of any valid length keeps its own key.
pub(crate) fn test_key(nickname: &str) -> AuthorKey {
    AuthorKey::from_bytes(Sha256::digest(nickname.as_bytes()).into())
}

/// The longest mesh id that a real mesh makes, from a 32-char name and a long relay URL: about 511 bytes.
pub(crate) fn longest_mesh_id() -> MeshId {
    use crate::protocol::{Lookup, Mesh, MeshConfig, MeshName, RelayList, Seed};

    let name = MeshName::try_new(&"a".repeat(32)).expect("a 32-char name");
    let mut best = None;
    for host in 1..400 {
        let url = format!("https://{}.example.com/", "r".repeat(host));
        let parsed: Result<RelayList, _> = url.parse();
        let Ok(list) = parsed else {
            continue;
        };
        let Ok(config) = MeshConfig::resolve(&[Lookup::Relay], Some(list), &[]) else {
            continue;
        };
        let Ok(mesh) = Mesh::try_new(Seed::new([4u8; 32]), name.clone(), config) else {
            continue;
        };
        let text = mesh.to_string();
        if text.len() > 512 {
            break;
        }
        if let Ok(id) = MeshId::try_new(&text) {
            best = Some(id);
        }
    }
    best.expect("a long valid mesh id")
}

/// The ports that a test leases: above the ports that need a privilege (below 1024) and below the
/// ephemeral ports of Linux (from 32768) and macOS (from 49152), which the system gives to each
/// socket that asks for any port.
const TEST_PORTS: Range<u16> = 20_000..32_000;

/// Take `port` for this test process, or `None` when a test holds it. The lock of its file lasts as
/// long as the file is open.
fn lease(port: u16) -> Option<File> {
    let folder = env::temp_dir().join("habilis-network-test-ports");
    fs::create_dir_all(&folder).expect("the folder of the port leases");
    let mut options = File::options();
    options.create(true).append(true);
    let lease_path = folder.join(port.to_string());
    let file = options.open(lease_path).expect("the lease file of a port");
    match file.try_lock() {
        Ok(()) => Some(file),
        Err(TryLockError::WouldBlock) => None,
        Err(TryLockError::Error(error)) => panic!("the lease of port {port}: {error}"),
    }
}

/// A loopback UDP port for a test that binds it later. No other test gets it while this test process
/// lives, and no socket held it when it was chosen.
pub(crate) fn free_udp_port() -> u16 {
    static LEASES: Mutex<Vec<File>> = Mutex::new(Vec::new());
    // Each test process starts at its own place, so that few leases are tried.
    let count = TEST_PORTS.len();
    let first = usize::try_from(process::id()).expect("a pid") * 16 % count;
    for step in 0..count {
        let place = u16::try_from((first + step) % count).expect("a place in the range");
        let port = TEST_PORTS.start + place;
        let Some(file) = lease(port) else { continue };
        if bind_error(port).is_none() {
            LEASES.lock().expect("the port leases").push(file);
            return port;
        }
    }
    panic!("no free port in {TEST_PORTS:?}");
}

/// Why `port` does not bind now, on the loopback address or on any address.
fn bind_error(port: u16) -> Option<io::Error> {
    [net::Ipv4Addr::LOCALHOST, net::Ipv4Addr::UNSPECIFIED]
        .into_iter()
        .find_map(|address| net::UdpSocket::bind((address, port)).err())
}

/// The state of each of `ports`, for the message of an assert that a busy port can fail.
pub(crate) fn port_states(ports: &[u16]) -> String {
    let states = ports.iter().map(|&port| match bind_error(port) {
        None => format!("{port} free"),
        Some(error) => format!("{port} {error}"),
    });
    let listed: Vec<String> = states.collect();
    listed.join(", ")
}

/// A deterministic endpoint id from `seed`, so a test can name the same peer
/// twice and assert on identity.
pub(crate) fn endpoint_id(seed: u8) -> EndpointId {
    endpoint_key(seed).public()
}

/// Registers `signal` as the signal acceptor of a router, and the nudge with it:
/// the peer that answers an offer of this node dials the nudge when the session
/// attaches, and a node that does not serve it rejects that dial with a WARN.
pub(crate) fn serve_signal(router: RouterBuilder, signal: impl ProtocolHandler) -> RouterBuilder {
    router
        .accept(transport::MESH_WEBRTC_SIGNAL_ALPN, signal)
        .accept(webrtc::NUDGE_ALPN, webrtc::NudgeAcceptor)
}

/// A relay url for a loopback listener that never accepts: the relay
/// handshake hangs, as it does on a rung that is slow to answer. Keep the
/// listener alive for as long as the url is in use.
#[cfg(feature = "host")]
pub(crate) fn silent_relay_rung() -> (net::TcpListener, RelayUrl) {
    let silent =
        net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a silent loopback listener");
    let address = silent.local_addr().expect("its address");
    let rung: RelayUrl = format!("http://{address}").parse().expect("a relay url");
    (silent, rung)
}

/// Run `body` on a fresh current-thread runtime, drop the runtime as
/// returning from `main` does, and return every ERROR logged meanwhile. That
/// drop is where iroh logs `Endpoint dropped without calling` for an endpoint
/// a task still held open.
#[cfg(feature = "host")]
pub(crate) fn errors_through_runtime_drop(body: impl Future<Output = ()>) -> String {
    let (logs, _guard) = LogCapture::start(tracing::Level::ERROR);
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(body);
    drop(runtime);
    logs.text()
}

/// A capture must see an event even when a thread with no subscriber of its own hit the same
/// callsite first. Run it alone in its process (`--exact`): then the capture is the only
/// dispatcher there is, the case that `tracing` answers from the calling thread's default alone.
#[cfg(feature = "multihop")]
mod log_capture_tests {
    use super::LogCapture;

    use std::thread;
    fn first_event() {
        tracing::debug!(target: "log-capture-test", "first event");
    }

    fn second_event() {
        tracing::debug!(target: "log-capture-test", "second event");
    }

    fn third_event() {
        tracing::debug!(target: "log-capture-test", "third event");
    }

    #[test]
    fn an_event_that_a_thread_without_a_subscriber_hit_first_still_reaches_the_capture() {
        let _trace_guard = ::habilis_network_test_tracing::init();
        let (logs, _guard) = LogCapture::start(tracing::Level::DEBUG);
        thread::spawn(|| {
            first_event();
            second_event();
            third_event();
        })
        .join()
        .expect("the other thread runs");
        first_event();
        second_event();
        third_event();
        let text = logs.text();
        let seen: usize = ["first event", "second event", "third event"]
            .iter()
            .filter(|line| text.contains(**line))
            .count();
        assert_eq!(seen, 3, "the capture saw {seen} of 3 events: {text}");
    }
}

/// TODO(pure): upstream `Message` is non-exhaustive with no constructor, so a test decodes one.
pub(crate) fn gossip_message(
    content: bytes::Bytes,
    scope: DeliveryScope,
    delivered_from: EndpointId,
) -> Message {
    let value = serde_json::to_value((content, scope, delivered_from)).expect("encode");
    serde_json::from_value(value).expect("decode")
}

/// Two valid nicknames must not share a key, or two fixture peers merge in the peer set and the
/// name map. A nickname holds up to 32 characters, so the key is a digest of the whole text.
#[cfg(test)]
mod test_key_tests {
    #[test]
    fn a_nickname_that_repeats_another_gets_its_own_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let thirty_two = "x".repeat(32);
        for (short, long) in [("a", "aa"), ("ab", "abab"), ("x", thirty_two.as_str())] {
            assert_ne!(
                super::test_key(short),
                super::test_key(long),
                "{short:?} and {long:?} share a key"
            );
        }
    }

    #[test]
    fn the_same_nickname_always_gives_the_same_key() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            super::test_key("swift-cedar"),
            super::test_key("swift-cedar"),
            "the same text gave two keys"
        );
    }
}

#[cfg(test)]
mod free_port_tests {
    use super::{TEST_PORTS, free_udp_port, lease};

    /// Each test runs in its own process, beside others: a port that one of them chose must be
    /// refused to the next, between the choice and the bind too.
    #[test]
    fn a_chosen_port_is_refused_to_a_second_taker() {
        let port = free_udp_port();
        assert!(lease(port).is_none(), "another test can take port {port}");
        assert!(TEST_PORTS.contains(&port), "port {port}");
        assert_ne!(free_udp_port(), port, "2 calls gave one port");
    }
}

/// The choice of a mesh that names `relays`.
pub(crate) fn custom_relays(relays: &[RelayUrl]) -> RelayChoice {
    let named = relays.iter().cloned().map(Into::into);
    RelayChoice::Custom(named.collect())
}

/// Sessions a test can hold without a negotiation. Clones share the set.
#[derive(Debug, Clone, Default)]
// the fake hub is shared by its handles
pub(crate) struct FakeHub(Arc<Mutex<HashSet<EndpointId>>>);

impl FakeHub {
    pub(crate) fn attach(&self, peer: EndpointId) {
        self.0.lock().expect("fake hub").insert(peer);
    }
}

impl Sessions for FakeHub {
    fn has_session(&self, peer: &EndpointId) -> bool {
        self.0.lock().expect("fake hub").contains(peer)
    }

    fn live_peers(&self) -> Vec<EndpointId> {
        let live = self.0.lock().expect("fake hub");
        live.iter().copied().collect()
    }

    fn detach(&self, peer: &EndpointId) -> bool {
        self.0.lock().expect("fake hub").remove(peer)
    }
}
