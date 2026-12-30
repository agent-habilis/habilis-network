//! What the doors of a **public** mesh do beside the 4 cases of `one_relay_out_public.rs`: a holder
//! with no doors, a holder at its ceiling, a topic join, 2 joiners at once, a holder that just
//! left, and a mesh that uses its relays for lookup only.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod filling_relay;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures_util::future;
use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Beacons, Inspect, Membership, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::Lookup;
use habilis_network::protocol::meshes::Transport;
use habilis_network::util::tuning::{DOOR_JOIN_INTERVAL, DOOR_KNOCK_SPACING, MIN_MAX_CONNECTIONS};
use iroh_relay::server::Server;
use tokio::sync::Mutex;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// How long the members have to form before the relay goes out.
const FORM_DEADLINE: Duration = Duration::from_mins(1);

/// How long a knock has to lead to 1 roster.
const LINK_DEADLINE: Duration = Duration::from_secs(20);

/// A holder at its ceiling may have given its 1 join of [`DOOR_JOIN_INTERVAL`] to another member
/// just before: it takes the joiner at the first round after that, and the dial follows. The margin
/// is for that dial on a slow runner. It stays under the 30 s that the joiner took while its rounds
/// backed off during the hold.
const CEILING_DEADLINE: Duration = DOOR_JOIN_INTERVAL
    .saturating_add(DOOR_KNOCK_SPACING)
    .saturating_add(Duration::from_secs(7));

/// How long a claim that a door held back for 30 s has to lead to 1 roster.
const HELD_DEADLINE: Duration = Duration::from_secs(90);

/// The 30 s of the hold, then the claim at once: without the claim window that the end of the hold
/// opens, it waits for heal ticks and takes about 68 s.
const ORPHAN_DEADLINE: Duration = Duration::from_secs(60);

/// The quiet moment before the holders are counted.
const QUIET: Duration = Duration::from_secs(3);

/// The tests of this binary share the captured log, so they run 1 at a time.
static SERIAL: Mutex<()> = Mutex::const_new(());

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
}

impl Member {
    async fn open(options: membership::JoinOptions) -> Self {
        let options = options.max_connections(MIN_MAX_CONNECTIONS);
        let (sink, events) = membership::json_sink();
        let membership = membership::join(&options, sink)
            .await
            .expect("open a member");
        Self {
            membership,
            _events: events,
        }
    }

    fn mesh(&self) -> String {
        self.membership.node.mesh_id().to_string()
    }

    async fn roster_size(&self) -> usize {
        self.membership
            .request(|reply| Request::Inspect(Inspect::PeerCount { reply }))
            .await
            .expect("the loop answers")
    }

    async fn close_doors(&self) {
        self.membership
            .request(|reply| Request::Beacons(Beacons::CloseDoors { reply }))
            .await
            .expect("the loop answers");
    }

    async fn drop_knocks(&self) {
        self.membership
            .request(|reply| Request::Beacons(Beacons::DropKnocks { reply }))
            .await
            .expect("the loop answers");
    }

    async fn leave(self) {
        let _ = self.membership.node.leave().await;
    }
}

fn base(nick: &str) -> membership::JoinOptions {
    membership::JoinOptions::default()
        .bind(Bind::Loopback)
        .nick(Some(nick.to_owned()))
}

fn urls(ladder: &[RelayUrl]) -> Vec<String> {
    ladder.iter().map(ToString::to_string).collect()
}

/// With relay lookup only, so no member finds another one but through `ladder`.
fn created(nick: &str, ladder: &[RelayUrl]) -> membership::JoinOptions {
    let options = base(nick).lookup(vec![Lookup::Relay]);
    options.relay_urls(urls(ladder))
}

/// A joiner by the mesh id alone.
fn joining(nick: &str, mesh: &str) -> membership::JoinOptions {
    base(nick).mesh(Some(mesh.to_owned()))
}

/// 3 relays, the first of which can be full.
struct Relays {
    ladder: [RelayUrl; 3],
    /// Shared with the first relay, which reads it for each client.
    full: Arc<AtomicBool>,
    _servers: [Server; 3],
}

async fn relays() -> Relays {
    let (first, first_server, full) = filling_relay::spawn_relay_that_fills().await;
    let (second, second_server) = test_relay::spawn_plain().await.expect("local relay");
    let (third, third_server) = test_relay::spawn_plain().await.expect("local relay");
    Relays {
        ladder: [first, second, third],
        full,
        _servers: [first_server, second_server, third_server],
    }
}

fn beacons_up() -> usize {
    let logs = habilis_network_test_tracing::captured_logs();
    let started = logs.matches("beacon role active").count();
    started.saturating_sub(logs.matches("beacon closed").count())
}

/// The captured lines that say who holds the beacon, and why.
fn beacon_lines(logs: &str) -> String {
    let marks = [
        "holder probe",
        "rendezvous read",
        "claim",
        "beacon assumed",
        "beacon role active",
        "ask who",
    ];
    let says = |line: &&str| marks.iter().any(|mark| line.contains(mark));
    let said: Vec<&str> = logs.lines().filter(says).collect();
    said.join("\n")
}

async fn holds_the_beacon(creator: &Member) {
    let node = &creator.membership.node;
    let id = node.endpoint_id().fmt_short().to_string();
    let started = Instant::now();
    loop {
        let logs = habilis_network_test_tracing::captured_logs();
        let mut lines = logs.lines();
        let held = lines.any(|line| line.contains("holder probe: ours") && line.contains(&id));
        if held {
            return;
        }
        assert!(
            started.elapsed() < FORM_DEADLINE,
            "the creator never read its rendezvous as its own:\n{}",
            beacon_lines(&logs)
        );
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// Wait until each of `members` has a roster of `size`, for at most `deadline`, which bounds each
/// read too.
async fn one_roster(members: &[&Member], size: usize, deadline: Duration) -> bool {
    let formed = async {
        loop {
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
    time::timeout(deadline, formed).await.is_ok()
}

fn run(body: impl Future<Output = ()>) {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::beacon=debug,habilis_network::lookup=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let _serial = SERIAL.lock().await;
        habilis_network_test_tracing::clear_captured_logs();
        body.await;
    });
}

/// The creator, with a member beside it, on 3 relays.
async fn formed(ladder: &[RelayUrl]) -> (Member, Member) {
    let creator = Member::open(created("creator", ladder)).await;
    holds_the_beacon(&creator).await;
    let early = Member::open(joining("early", &creator.mesh())).await;
    let pair = one_roster(&[&creator, &early], 2, FORM_DEADLINE).await;
    assert!(pair, "the mesh never formed");
    (creator, early)
}

/// **A holder with no doors is joined as before**: through the rendezvous.
#[test]
fn a_holder_with_no_doors_is_joined_through_the_rendezvous() {
    run(async {
        let relays = relays().await;
        let (creator, early) = formed(&relays.ladder).await;
        creator.close_doors().await;
        early.close_doors().await;

        let late = Member::open(joining("late", &creator.mesh())).await;
        let linked = one_roster(&[&creator, &early, &late], 3, FORM_DEADLINE).await;

        assert!(linked, "no roster of 3");
        time::sleep(QUIET).await;
        assert_eq!(beacons_up(), 1, "1 holder");
        late.leave().await;
        early.leave().await;
        creator.leave().await;
    });
}

/// **With no door that answers, a joiner claims as before**, and holds a beacon of its own when
/// the first relay is full.
#[test]
fn a_joiner_claims_as_before_when_no_door_answers() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        let (creator, early) = formed(&relays.ladder).await;
        creator.close_doors().await;
        early.close_doors().await;
        relays.full.store(true, Ordering::SeqCst);

        let late = Member::open(joining("late", &creator.mesh())).await;
        let started = Instant::now();
        while beacons_up() < 2 {
            assert!(
                started.elapsed() < FORM_DEADLINE,
                "the joiner never claimed"
            );
            time::sleep(Duration::from_millis(250)).await;
        }

        late.leave().await;
        early.leave().await;
        creator.leave().await;
    });
}

/// **A holder at its connection ceiling links the joiner of a knock.**
#[test]
fn a_holder_at_its_ceiling_links_a_knock() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        let (creator, early) = formed(&relays.ladder).await;
        let mut others = vec![early];
        for index in 0..MIN_MAX_CONNECTIONS {
            let nick = format!("member{index}");
            others.push(Member::open(joining(&nick, &creator.mesh())).await);
        }
        let size = others.len() + 1;
        let mut members: Vec<&Member> = others.iter().collect();
        members.push(&creator);
        assert!(
            one_roster(&members, size, FORM_DEADLINE).await,
            "the mesh of {size} never formed"
        );
        relays.full.store(true, Ordering::SeqCst);

        let late = Member::open(joining("late", &creator.mesh())).await;
        members.push(&late);
        let linked = one_roster(&members, size + 1, CEILING_DEADLINE).await;

        let logs = habilis_network_test_tracing::captured_logs();
        assert!(linked, "no roster of {}", size + 1);
        assert!(
            logs.contains("at_ceiling=true"),
            "the holder was not at its ceiling"
        );
        late.leave().await;
        future::join_all(others.into_iter().map(Member::leave)).await;
        creator.leave().await;
    });
}

/// **A holder of a lookup-only mesh at its direct ceiling makes no probe for a knock**, which is a
/// known limit. The joiner still ends in the 1 group, through the rendezvous.
#[test]
fn a_lookup_only_holder_at_its_ceiling_still_ends_in_1_group() {
    run(async {
        let relays = relays().await;
        let options = created("creator", &relays.ladder);
        let creator = Member::open(options.transport([Transport::Udp, Transport::WebRtc])).await;
        holds_the_beacon(&creator).await;
        let mut others = Vec::new();
        for index in 0..=MIN_MAX_CONNECTIONS {
            let nick = format!("member{index}");
            others.push(Member::open(joining(&nick, &creator.mesh())).await);
        }
        let size = others.len() + 1;
        let mut members: Vec<&Member> = others.iter().collect();
        members.push(&creator);
        assert!(
            one_roster(&members, size, FORM_DEADLINE).await,
            "the mesh of {size} never formed"
        );

        let late = Member::open(joining("late", &creator.mesh())).await;
        members.push(&late);
        let linked = one_roster(&members, size + 1, HELD_DEADLINE).await;

        assert!(linked, "no roster of {}", size + 1);
        time::sleep(QUIET).await;
        assert_eq!(beacons_up(), 1, "1 holder");
        late.leave().await;
        future::join_all(others.into_iter().map(Member::leave)).await;
        creator.leave().await;
    });
}

/// **A joiner with no UDP links through a door**: the holder opens a `WebRTC` session to it.
#[test]
fn a_joiner_with_no_udp_links_through_a_door() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        // The transport list is of the mesh: the joiner takes it from the id.
        let options = created("creator", &relays.ladder);
        let creator = Member::open(options.transport([Transport::WebRtc])).await;
        holds_the_beacon(&creator).await;
        relays.full.store(true, Ordering::SeqCst);

        let late = Member::open(joining("late", &creator.mesh())).await;
        let linked = one_roster(&[&creator, &late], 2, LINK_DEADLINE).await;

        let logs = habilis_network_test_tracing::captured_logs();
        assert!(linked, "no roster of 2");
        assert!(logs.contains("lane=WebRtc"), "no knock asked for the lane");
        assert_eq!(beacons_up(), 1, "1 holder");
        late.leave().await;
        creator.leave().await;
    });
}

/// **A holder that answers and dies before the link does not leave the joiner waiting for ever**:
/// the joiner takes the rendezvous over once its claim is no longer held.
#[test]
fn a_joiner_takes_over_when_the_holder_dies_after_its_answer() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        let creator = Member::open(created("creator", &relays.ladder)).await;
        holds_the_beacon(&creator).await;
        creator.drop_knocks().await;
        relays.full.store(true, Ordering::SeqCst);
        let mesh = creator.mesh();

        let late = Member::open(joining("late", &mesh)).await;
        let started = Instant::now();
        while !habilis_network_test_tracing::captured_logs().contains("the claim waits") {
            assert!(started.elapsed() < LINK_DEADLINE, "no answer of a door");
            time::sleep(Duration::from_millis(50)).await;
        }
        habilis_network_test_tracing::clear_captured_logs();
        creator.leave().await;

        let left = Instant::now();
        while !habilis_network_test_tracing::captured_logs().contains("beacon assumed") {
            assert!(
                left.elapsed() < ORPHAN_DEADLINE,
                "nobody took the rendezvous over"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        println!("taken over after {:?}", left.elapsed());
        late.leave().await;
    });
}

/// **A join by topic links to the holder** and holds no beacon of its own.
#[test]
fn a_topic_join_with_the_first_relay_full_links_to_the_holder() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        // A topic is 1 mesh for all who name it, so each run has its own.
        let run_number: u64 = rand::random();
        let topic = format!("habilis-network-door-topic-{run_number:x}");
        let on_topic = |nick: &str| {
            let options = created(nick, &relays.ladder).topic_lookups([Lookup::Relay]);
            options.topic(Some(topic.clone()))
        };
        let creator = Member::open(on_topic("creator")).await;
        // Each member logs this one as it opens. A log with no debug line would fail the wait below
        // with no cause, and would pass the check of the lookups at the end, which says nothing.
        assert!(
            habilis_network_test_tracing::captured_logs()
                .contains("registered a direct peer address with the endpoint"),
            "no debug line of `habilis_network::lookup` in the log: is `RUST_LOG` set without it?"
        );
        holds_the_beacon(&creator).await;
        let early = Member::open(on_topic("early")).await;
        assert!(
            one_roster(&[&creator, &early], 2, FORM_DEADLINE).await,
            "the topic never formed"
        );
        relays.full.store(true, Ordering::SeqCst);

        let late = Member::open(on_topic("late")).await;
        let linked = one_roster(&[&creator, &early, &late], 3, LINK_DEADLINE).await;

        assert!(linked, "no roster of 3");
        time::sleep(QUIET).await;
        assert_eq!(beacons_up(), 1, "1 holder");
        // A topic takes every lookup unless a test says which, and no member of this test may
        // reach the public DHT or the local network.
        let logs = habilis_network_test_tracing::captured_logs();
        for wired in [
            "mainline DHT address-lookup wired",
            "mDNS address-lookup wired",
        ] {
            assert!(!logs.contains(wired), "a member logged `{wired}`");
        }
        late.leave().await;
        early.leave().await;
        creator.leave().await;
    });
}

/// **2 joiners at once both link**, and neither holds a beacon.
#[test]
fn two_joiners_at_once_both_link() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        let (creator, early) = formed(&relays.ladder).await;
        relays.full.store(true, Ordering::SeqCst);
        let mesh = creator.mesh();

        let (first, second) = tokio::join!(
            Member::open(joining("first", &mesh)),
            Member::open(joining("second", &mesh)),
        );
        let linked = one_roster(&[&creator, &early, &first, &second], 4, LINK_DEADLINE).await;

        assert!(linked, "no roster of 4");
        time::sleep(QUIET).await;
        assert_eq!(beacons_up(), 1, "1 holder");
        first.leave().await;
        second.leave().await;
        early.leave().await;
        creator.leave().await;
    });
}

/// **A join just after the holder left ends in 1 group**, although nobody may hold a beacon when
/// it knocks.
#[test]
fn a_join_just_after_the_holder_left_ends_in_1_group() {
    run(async {
        let relays = relays().await;
        let (creator, early) = formed(&relays.ladder).await;
        let mesh = creator.mesh();
        // A claim again of the creator logs the close of its old beacon. That line after the clear
        // would make the count 1 too low, so every such close has to be logged by then.
        let settled_by = Instant::now() + ORPHAN_DEADLINE;
        while beacons_up() != 1 {
            assert!(
                Instant::now() < settled_by,
                "the creator did not settle on 1 beacon within {ORPHAN_DEADLINE:?}:\n{}",
                beacon_lines(&habilis_network_test_tracing::captured_logs())
            );
            time::sleep(Duration::from_millis(100)).await;
        }
        // The creator still holds its beacon here, and the close of a beacon at a leave logs
        // nothing: it is not in the count, which has only the claims from here on.
        habilis_network_test_tracing::clear_captured_logs();
        creator.leave().await;

        let late = Member::open(joining("late", &mesh)).await;
        let linked = one_roster(&[&early, &late], 2, HELD_DEADLINE).await;

        assert!(linked, "no roster of 2");
        // Both can claim before either sees the claim of the other, and both hold until a holder
        // probe reads the rival. That probe runs on the heal tick of 15 s, so the roster can come
        // first, and a count of 1 can be the moment between the 2 claims. So the count has to stay
        // 1 for the quiet time, and the bound holds some ticks.
        let claimed_by = Instant::now() + ORPHAN_DEADLINE;
        let mut alone_since: Option<Instant> = None;
        while alone_since.is_none_or(|since| since.elapsed() < QUIET) {
            assert!(
                Instant::now() < claimed_by,
                "no 1 holder for {QUIET:?} within {ORPHAN_DEADLINE:?}:\n{}",
                beacon_lines(&habilis_network_test_tracing::captured_logs())
            );
            time::sleep(Duration::from_millis(100)).await;
            alone_since = if beacons_up() == 1 {
                alone_since.or_else(|| Some(Instant::now()))
            } else {
                None
            };
        }
        late.leave().await;
        early.leave().await;
        // Whether `early` and `late` both claim the rendezvous before either sees the claim of
        // the other decides it: the relay warns only when both are on it at once.
        let same_id = (
            "iroh::socket::transports::relay::actor",
            "Another endpoint connected with the same endpoint id",
        );
        if habilis_network_test_tracing::saw_warn(same_id.0, same_id.1) {
            habilis_network_test_tracing::expect_warn(same_id.0, same_id.1);
        }
    });
}

/// **A mesh that uses its relays for lookup only links a knock too**, over a direct path.
#[test]
fn a_lookup_only_mesh_with_the_first_relay_full_links_the_joiner() {
    run(async {
        habilis_network_test_tracing::expect_warn("iroh_relay::server::http_server", "relay full");
        let relays = relays().await;
        let options = created("creator", &relays.ladder);
        let creator = Member::open(options.transport([Transport::Udp, Transport::WebRtc])).await;
        holds_the_beacon(&creator).await;
        let early = Member::open(joining("early", &creator.mesh())).await;
        assert!(
            one_roster(&[&creator, &early], 2, FORM_DEADLINE).await,
            "the mesh never formed"
        );
        relays.full.store(true, Ordering::SeqCst);

        let late = Member::open(joining("late", &creator.mesh())).await;
        let linked = one_roster(&[&creator, &early, &late], 3, LINK_DEADLINE).await;

        assert!(linked, "no roster of 3");
        late.leave().await;
        early.leave().await;
        creator.leave().await;
    });
}
