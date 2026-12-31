//! A directed send that waits on a dial does not stop the node.
//!
//! The daemon runs one `select!`. A directed send to a member with no pooled connection dials it,
//! then waits for a direct path, and while the loop awaits that, no other request of the node is
//! served. The test cuts UDP from alice to bob, so that the cold dial has no direct path to wait
//! for, sends a directed message, and asks alice a local question while the send is still waiting.
//! The ordering is the assertion: alice answers the local question before the send gives up.
//! A clock ceiling alone would pass on a fast host, so the send must take longer than the local
//! answer by a wide margin, and the test says so when it did not.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{
    self, Blocking, DialHold, Inspect, InspectTest, Linking, Membership, Messaging, MessagingTest,
    Request,
};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use tokio::sync::mpsc::UnboundedReceiver;

use habilis_network::net::test_relay;
use tokio::time;
const FORMATION: Duration = Duration::from_mins(1);
/// The local request goes out this long after the send, so that the send is already in the loop.
const ASK_AFTER: Duration = Duration::from_millis(200);
/// A local answer later than this, after the ask, is a stall whatever the send does.
const LOCAL_CEILING: Duration = Duration::from_secs(2);
/// The send must wait at least this long, or the test did not make the loop wait and proves nothing.
const PREMISE: Duration = Duration::from_secs(1);
/// How long alice may take to have no pooled connection to bob and no send to bob in flight. A send
/// in flight ends within the path budget (5 s) after its dial.
const COLD_TAKES: Duration = Duration::from_secs(15);
/// How long the first send may take to reach the hold of its outcome: its dial and its path budget
/// (5 s), and a margin.
const HOLD_REACHED: Duration = Duration::from_secs(15);
/// A cold send that dials on its own waits at least the path budget (5 s). A send that joins the held
/// dial ends at once when the hold is released.
const OWN_DIAL: Duration = Duration::from_secs(3);
/// How long iroh may take to re-run path selection after the block. It reads the path list on its
/// path-stat updates, which come within a few seconds.
const BLOCK_TAKES_EFFECT: Duration = Duration::from_secs(30);
/// The send of the warm test must still wait this long after it started, or it was refused before the wait.
const WAIT_PREMISE: Duration = Duration::from_millis(500);
/// The path-select budget of a send (5 s) and a margin.
const PATH_BUDGET: Duration = Duration::from_secs(8);
/// The wait of a send for an allowed path (`PATH_SELECT_TIMEOUT`, which is not public).
const PATH_SELECT: Duration = Duration::from_secs(5);
/// The budget of a dial (`DIAL_TIMEOUT`, which is not public).
const DIAL: Duration = Duration::from_secs(3);
/// A send on a pooled connection that must fail on the relay refusal ends within this. It waits for
/// a path, replaces the connection, since a path that idled out is not opened again on it, and
/// waits once more on the new one: 2 path waits, the dial between them, and a margin.
const REFUSAL_BUDGET: Duration = PATH_SELECT
    .saturating_mul(2)
    .saturating_add(DIAL)
    .saturating_add(Duration::from_secs(1));
/// The cooldown text of the pool (`COOLDOWN_REFUSED`), which is not public.
const COOLDOWN_TEXT: &str = "unicast dial on cooldown after a recent failure";
/// The relay refusal of the pool (`RELAY_REFUSED`), which is not public.
const RELAY_TEXT: &str = "the relay is lookup only on this mesh";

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

    async fn create(nick: &str, relay: &RelayUrl) -> Self {
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let options = options
            .transport(vec![Transport::Udp])
            .relay_urls(vec![relay.to_string()]);
        Self::open(&options).await
    }

    async fn join(nick: &str, creator: &Self) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .mesh(Some(mesh));
        Self::open(&options).await
    }

    async fn knows(&self, nick: &str) -> bool {
        let json = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await
            .unwrap_or_default();
        json.contains(&format!("\"{nick}\""))
    }

    async fn until_knows(&self, nick: &str) {
        let formation_ends = Instant::now() + FORMATION;
        while !self.knows(nick).await {
            assert!(
                Instant::now() < formation_ends,
                "the member did not learn {nick} within {FORMATION:?}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Cut UDP from this member to `peer`, and wait until the selected path to it is the relay.
    async fn cut_udp_to(&self, nick: &str, peer: &Self) {
        self.block_udp_to(peer.membership.node.bound_ports().to_vec())
            .await;
        // `BlockUdpTo` returns before iroh has re-run path selection, and a connection that is opened
        // before it does rides the UDP path that iroh still holds. Wait until the path to the peer has
        // left UDP, so that a connection to it reads relay.
        let block_ends = Instant::now() + BLOCK_TAKES_EFFECT;
        while self.selected_rung(nick).await != Some("relay") {
            assert!(
                Instant::now() < block_ends,
                "the path to {nick} did not leave UDP within {BLOCK_TAKES_EFFECT:?}"
            );
            time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// A directed send over the normal path, the warm fast path included.
    async fn send(&self, to: &str, text: &str) -> Result<(), String> {
        let to = membership::parse_to(Some(to)).expect("a nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        self.membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }))
            .await
            .expect("the loop answers")
    }

    /// The texts of the directed messages that arrived since the last call.
    fn arrived(&mut self) -> Vec<String> {
        let mut texts = Vec::new();
        while let Ok(message) = self.membership.inbound.try_recv() {
            if message.directed {
                texts.push(message.text);
            }
        }
        texts
    }

    async fn block_udp_to(&self, ports: Vec<u16>) {
        self.membership
            .request(|reply| {
                Request::Blocking(Blocking::BlockUdpTo {
                    remote_ports: ports,
                    reply,
                })
            })
            .await
            .expect("the loop answers");
    }

    /// A directed send that never takes the warm fast path: see [`MessagingTest::SendCold`].
    async fn send_cold(&self, to: &str, text: &str) -> Result<(), String> {
        let to = membership::parse_to(Some(to)).expect("a nickname");
        let body = membership::msg_body(text).expect("fits one frame");
        self.membership
            .request(|reply| Request::MessagingTest(MessagingTest::SendCold { to, body, reply }))
            .await
            .expect("the loop answers")
    }

    /// The rung of the selected path on the connection of alice to `peer`: `udp`, `relay`, and so
    /// on. `None` while no path is selected.
    async fn selected_rung(&self, peer: &str) -> Option<&'static str> {
        self.membership
            .request(|reply| {
                Request::InspectTest(InspectTest::SelectedRung {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
    }

    /// Forget the pooled connection to `peer` and put it on the dial-failure cooldown.
    async fn note_dial_failure(&self, peer: &str) {
        self.membership
            .request(|reply| {
                Request::Linking(Linking::NoteDialFailure {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
            .expect("alice knows bob");
    }

    /// Forget that `peer` is proven direct, so that the node reads no path for the pair, as it
    /// does before the first probe.
    async fn forget_direct(&self, peer: &str) {
        self.membership
            .request(|reply| {
                Request::Linking(Linking::ForgetDirect {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
            .expect("alice knows bob");
    }

    /// Hold the outcome of the next dial to `peer`: see [`Linking::HoldDialOutcome`].
    async fn hold_dial_outcome(&self, peer: &str) -> DialHold {
        self.membership
            .request(|reply| {
                Request::Linking(Linking::HoldDialOutcome {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
            .expect("alice knows bob")
    }

    /// Whether a send to `peer` has a dial or a path wait in flight: see [`InspectTest::DialInFlight`].
    async fn dial_in_flight(&self, peer: &str) -> bool {
        self.membership
            .request(|reply| {
                Request::InspectTest(InspectTest::DialInFlight {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
            .expect("alice knows bob")
    }

    /// Wait until the next send to `peer` is cold and dials on its own: no pooled connection, and
    /// no send in flight whose outcome the send would take. A probe of the direct path can pool a
    /// connection again, and a send of the engine (a backfill, a digest) can dial `peer` at any
    /// time, so the test asks until both are gone.
    async fn until_send_is_cold(&self, peer: &str) {
        let cold_ends = Instant::now() + COLD_TAKES;
        loop {
            let pooled = self.forget_unicast(peer).await;
            if !pooled && !self.dial_in_flight(peer).await {
                return;
            }
            assert!(
                Instant::now() < cold_ends,
                "alice still had a connection or a send to {peer} after {COLD_TAKES:?}"
            );
            time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Whether a unicast connection to `peer` was pooled, and is forgotten now.
    async fn forget_unicast(&self, peer: &str) -> bool {
        self.membership
            .request(|reply| {
                Request::Linking(Linking::ForgetUnicast {
                    peer: peer.to_owned(),
                    reply,
                })
            })
            .await
            .expect("the loop answers")
            .expect("alice knows bob")
    }
}

#[test]
fn a_directed_send_that_waits_on_a_dial_does_not_stop_the_node() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let bob = Member::join("bob", &alice).await;

        alice.until_knows("bob").await;
        alice.cut_udp_to("bob", &bob).await;

        // The send must dial on its own. A pooled connection would answer it at once, and a send of
        // the engine to bob in flight would give it the outcome of that dial, as soon as it ends.
        alice.until_send_is_cold("bob").await;

        let started = Instant::now();
        let send = async {
            let verdict = alice.send_cold("bob", "hello").await;
            (verdict, started.elapsed())
        };
        let local = async {
            time::sleep(ASK_AFTER).await;
            let _ = alice.knows("bob").await;
            started.elapsed()
        };
        let ((verdict, send_done), local_done) = tokio::join!(send, local);

        let _ = bob.membership.node.leave().await;
        let _ = alice.membership.node.leave().await;

        assert!(
            send_done >= PREMISE,
            "the send took {send_done:?} and returned {verdict:?}: it did not wait on a dial, so this run proves nothing"
        );
        assert!(
            verdict.is_err(),
            "a directed send with no direct path must still tell the sender it was refused"
        );
        assert!(
            local_done < send_done,
            "alice answered the local request at {local_done:?}, after the send gave up at \
         {send_done:?}: the loop served nothing while it waited on the dial"
        );
        assert!(
            local_done < ASK_AFTER + LOCAL_CEILING,
            "alice answered the local request at {local_done:?}, more than {LOCAL_CEILING:?} after it was asked"
        );
    });
}

/// **A cold send after a send in flight to the same peer dials on its own.**
///
/// A cold send that registers while another send to bob waits on its path takes the outcome of
/// that send when it ends, and waits only for the rest of its path budget. The dial test above
/// must not meet that case, or it proves nothing: it waits until alice has no send to bob in
/// flight. Here the first send holds its outcome after its path wait, so it is in flight when the
/// second send starts, for as long as the test wants and with no clock window. The hold is
/// released after the second send reached the loop, and the wait makes the second send dial on
/// its own.
#[test]
fn a_cold_send_after_a_send_in_flight_dials_on_its_own() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let bob = Member::join("bob", &alice).await;

        alice.until_knows("bob").await;
        alice.cut_udp_to("bob", &bob).await;
        alice.until_send_is_cold("bob").await;

        let (reached, release) = alice.hold_dial_outcome("bob").await;
        let first = alice.send_cold("bob", "first");
        let second = async {
            time::timeout(HOLD_REACHED, reached)
                .await
                .expect("the first send reaches the hold of its outcome")
                .expect("the hold stays set until the first send reaches it");
            let joined = alice.dial_in_flight("bob").await;
            let send = async {
                alice.until_send_is_cold("bob").await;
                let started = Instant::now();
                let verdict = alice.send_cold("bob", "second").await;
                (verdict, started.elapsed())
            };
            // The release asks the loop once before it lets the first send go on. The join is
            // biased, so the first request of the second send reaches the loop before that one.
            let release_after_send = async {
                let _ = alice.dial_in_flight("bob").await;
                let _ = release.send(());
            };
            let ((verdict, took), ()) = tokio::join!(biased; send, release_after_send);
            (joined, verdict, took)
        };
        let (first_verdict, (joined, second_verdict, second_took)) = tokio::join!(first, second);

        let _ = bob.membership.node.leave().await;
        let _ = alice.membership.node.leave().await;

        assert!(
            joined,
            "the first send was not in flight when the second one started, so this run proves nothing"
        );
        assert!(
            first_verdict.is_err() && second_verdict.is_err(),
            "a send with no direct path is refused: {first_verdict:?}, {second_verdict:?}"
        );
        assert!(
            second_took >= OWN_DIAL,
            "the second send took {second_took:?} and returned {second_verdict:?}: it took the \
             outcome of the first send, not a dial of its own"
        );
    });
}

/// **A directed send on a warm connection that reads relay waits for the path that comes.**
///
/// A pooled connection whose selected path is the relay is not a refusal: its direct path can
/// still be forming. The send waits on a task of its own, so the node serves other requests, and
/// when UDP is back before the budget ends, the frame goes out once. The test cuts UDP after a
/// first message pooled the connection, sends while the path reads relay, and gives UDP back.
///
/// The pair stays `Direct` after the cut here, because this mesh has no `WebRTC`: the admission
/// demote does nothing. On a mesh with `WebRTC`, the same cut stores the pair as `RelayOnly`, and
/// the send then waits for the path like any other.
#[test]
fn a_directed_send_on_a_warm_connection_that_reads_relay_waits_and_arrives_once_udp_is_back() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let mut bob = Member::join("bob", &alice).await;
        alice.until_knows("bob").await;

        // The first message pools the connection that the next send finds warm. It tries until the
        // pair is direct, as a caller does.
        let warm_ends = Instant::now() + FORMATION;
        while let Err(refusal) = alice.send("bob", "warm").await {
            assert!(
                Instant::now() < warm_ends,
                "the first message did not go out within {FORMATION:?}: {refusal}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        alice.cut_udp_to("bob", &bob).await;

        let verdict = {
            let send = alice.send("bob", "hello");
            tokio::pin!(send);
            // The premise: the send is still waiting. An answer here is a refusal before the wait, and
            // the run proves nothing about the wait.
            let early = time::timeout(WAIT_PREMISE, &mut send).await;
            assert!(
                early.is_err(),
                "the send answered {early:?} within {WAIT_PREMISE:?}: it did not wait for a path"
            );
            alice.block_udp_to(Vec::new()).await;
            time::timeout(PATH_BUDGET, send)
                .await
                .expect("the send ends within the path budget")
        };
        assert_eq!(
            verdict,
            Ok(()),
            "UDP came back during the wait, so the send must go out"
        );

        let arrival_ends = Instant::now() + PATH_BUDGET;
        let mut texts = Vec::new();
        while !texts.iter().any(|text| text == "hello") {
            assert!(
                Instant::now() < arrival_ends,
                "bob did not read the message; it read {texts:?}"
            );
            time::sleep(Duration::from_millis(100)).await;
            texts.extend(bob.arrived());
        }
        time::sleep(Duration::from_secs(1)).await;
        texts.extend(bob.arrived());
        let hellos = texts.iter().filter(|text| *text == "hello").count();
        let _ = bob.membership.node.leave().await;
        let _ = alice.membership.node.leave().await;
        assert_eq!(hellos, 1, "bob read the message {hellos} times: {texts:?}");
    });
}

/// **The reply of a send to a peer on the dial-failure cooldown names the cooldown.**
///
/// The pool refuses the send with a context and the cooldown text below it. The `Messaging::Send`
/// reply is the text that a user reads, so it must print the whole chain and not the outer message.
#[test]
fn the_reply_of_a_send_to_a_peer_on_the_dial_failure_cooldown_names_the_cooldown() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let bob = Member::join("bob", &alice).await;
        alice.until_knows("bob").await;

        // A send before the node is meshed is refused for another reason, so the first message tries
        // until it goes out. The cooldown then replaces the connection that it pooled.
        let warm_ends = Instant::now() + FORMATION;
        while let Err(refusal) = alice.send("bob", "warm").await {
            assert!(
                Instant::now() < warm_ends,
                "the first message did not go out within {FORMATION:?}: {refusal}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        alice.note_dial_failure("bob").await;
        let verdict = alice.send("bob", "hello").await;

        let _ = bob.membership.node.leave().await;
        let _ = alice.membership.node.leave().await;
        let refusal = verdict.expect_err("the cooldown refuses the send");
        assert!(
            refusal.contains(COOLDOWN_TEXT),
            "the reply names the cooldown, and it reads: {refusal}"
        );
    });
}

/// **The reply of a send that fails on its dial task names the cause.**
///
/// A pooled connection that reads relay is waited on by a task, so the failure after the path
/// waits does not come back from the send itself. That reply is built on another arm of the
/// reply code than the cooldown refusal, and it must print the whole chain too.
#[test]
fn the_reply_of_a_send_that_fails_on_its_dial_task_names_the_relay_refusal() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let bob = Member::join("bob", &alice).await;
        alice.until_knows("bob").await;

        let warm_ends = Instant::now() + FORMATION;
        while let Err(refusal) = alice.send("bob", "warm").await {
            assert!(
                Instant::now() < warm_ends,
                "the first message did not go out within {FORMATION:?}: {refusal}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        alice.cut_udp_to("bob", &bob).await;

        let verdict = time::timeout(REFUSAL_BUDGET, alice.send("bob", "late"))
            .await
            .expect("the send ends within the refusal budget");

        let _ = bob.membership.node.leave().await;
        let _ = alice.membership.node.leave().await;
        let refusal = verdict.expect_err("no direct path comes back, so the send fails");
        assert!(
            refusal.contains(RELAY_TEXT),
            "the reply names the relay refusal, and it reads: {refusal}"
        );
    });
}

/// **A send to an unprobed pair whose only path is the relay is refused and delivers nothing.**
///
/// A directed send is not held for want of a probe: the node reads no path for the pair, so
/// it dials and waits for a direct path. The safety of a lookup-only mesh is the live path of the
/// connection, so the frame must not go out while the path reads relay. The test cuts UDP, erases
/// the proof of the pair, and sends. The send fails inside the refusal budget, with the relay refusal
/// after a wait or with a hold if the path watcher read the pair first, and bob reads nothing. The
/// accept side holds a connection on a relay path unread, so the test proves that bob reads
/// nothing, and not that the relay carried no byte.
#[test]
fn a_directed_send_to_an_unprobed_pair_on_the_relay_is_refused_and_bob_reads_nothing() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let alice = Member::create("alice", &relay).await;
        let mut bob = Member::join("bob", &alice).await;
        alice.until_knows("bob").await;

        let warm_ends = Instant::now() + FORMATION;
        while let Err(refusal) = alice.send("bob", "warm").await {
            assert!(
                Instant::now() < warm_ends,
                "the first message did not go out within {FORMATION:?}: {refusal}"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        let arrival_ends = Instant::now() + PATH_BUDGET;
        let mut earlier = Vec::new();
        while !earlier.iter().any(|text| text == "warm") {
            assert!(
                Instant::now() < arrival_ends,
                "bob did not read the first message; it read {earlier:?}"
            );
            time::sleep(Duration::from_millis(100)).await;
            earlier.extend(bob.arrived());
        }
        alice.cut_udp_to("bob", &bob).await;
        alice.forget_direct("bob").await;

        let started = Instant::now();
        let verdict = time::timeout(REFUSAL_BUDGET, alice.send("bob", "late"))
            .await
            .expect("the send ends within the refusal budget");
        let waited = started.elapsed();
        time::sleep(Duration::from_secs(1)).await;
        let read = bob.arrived();

        let _ = bob.membership.node.leave().await;
        let _ = alice.membership.node.leave().await;
        let refusal = verdict.expect_err("the only path is the relay, so the send fails");
        assert!(
            refusal.contains(RELAY_TEXT),
            "the reply names the relay refusal, and it reads: {refusal}"
        );
        assert!(
            waited >= WAIT_PREMISE,
            "the send was refused after {waited:?} with no wait: {refusal}"
        );
        assert!(
            read.is_empty(),
            "bob read {read:?} over a path that is the relay on a lookup-only mesh"
        );
    });
}
