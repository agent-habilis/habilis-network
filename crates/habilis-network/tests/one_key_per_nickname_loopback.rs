//! A nickname is bound to one key on a mesh. A second key under the nickname is not admitted: the two
//! holders do not see the messages of each other, and the node that sees the claim raises one error event.
//!
//! Three members on a local relay and the real transport: alpha creates the mesh as `dup`, beta joins the
//! same mesh as `dup` too (a second key under the nickname), and an observer joins as `samenick-obs`. Neither
//! of the two `dup` members has a runtime base, so no host lock refuses the second one: the gate that
//! this test pins is the one of the engine, between two members of one mesh.
//!
//! A gossip holds no log, and a message that is sent before the links exist is lost. So the observer
//! sends again, up to `ROUNDS` times, until one message reaches both holders: the proof that the mesh is up and that
//! each holder hears the observer. The messages of the two holders must reach nobody under the other
//! one's name. The 2 holder-to-holder asserts hold with the gate off too, because another layer drops the frames of
//! an unproven session: they pin the end result between the holders. The product admits the first key
//! before a proof binds the nickname, and ends that session when the proof of the other key arrives
//! (`proof_exchange.rs:240-243`), so for a moment the observer can hear both. The test waits until the
//! binding has settled at the observer (a holder raised the held event, and the roster of the observer
//! holds one `dup` row for `SETTLE_STABLE`), and only then counts: the observer hears exactly 1 of the 2
//! holders, the end result of the binding of a nickname to one key, and not what it heard in the window.
//! Turning off the 2 sites of the gate
//! (the binding of the first proof, and the claim of our own nickname) does not change what the observer
//! hears, because another layer keeps the second key out as well. A holder is also told when only the observer
//! refuses it, so the held event of this mesh does not show that the holders refuse each other: the mesh of the 2
//! holders alone does, in the second test.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Inspect, Membership, Messaging, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::Lookup;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// How many times the observer sends, until one message reaches both holders.
const ROUNDS: usize = 6;
/// How long the test waits for a message to come, or for a message that must not come.
const WAIT: Duration = Duration::from_secs(5);
/// How long the test waits for the binding of the nickname to settle at the observer. The window that
/// it waits out is the time between the first frame of the first key and the proof of the other key: it
/// measured about 30 ms in a failing run with 24 copies of this test at once, so this is 2000 times that:
/// a run that does not settle in a minute has a proof that never arrives, which is a fault and not load.
const SETTLE_DEADLINE: Duration = Duration::from_secs(60);
/// How long the roster of the observer must hold the same single holder before the binding counts as
/// settled: 100 times the window of the failing run, so that a proof that is still on its way
/// shows as a change of the roster.
const SETTLE_STABLE: Duration = Duration::from_secs(3);

struct Member {
    membership: Membership,
    events: UnboundedReceiver<String>,
    texts: Vec<String>,
    event_lines: Vec<String>,
}

impl Member {
    async fn open(options: &membership::JoinOptions) -> Self {
        let (sink, events) = membership::json_sink();
        let membership = membership::join(options, sink)
            .await
            .expect("open a member");
        Self {
            membership,
            events,
            texts: Vec::new(),
            event_lines: Vec::new(),
        }
    }

    async fn create(nick: &str, relay: &RelayUrl) -> Self {
        let named = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()));
        let options = named
            .lookup(vec![Lookup::Relay])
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

    /// A broadcast, which is a `msg` with no addressee.
    async fn broadcast(&self, text: &str) {
        let body = membership::msg_body(text).expect("fits one frame");
        let sent = self
            .membership
            .request(|reply| {
                Request::Messaging(Messaging::Send {
                    to: None,
                    body,
                    reply,
                })
            })
            .await
            .expect("the loop answers");
        sent.expect("the broadcast is sent");
    }

    /// Whether a broadcast with this text has reached this member, and the events that it raised.
    fn saw(&mut self, text: &str) -> bool {
        while let Ok(message) = self.membership.inbound.try_recv() {
            if !message.directed {
                self.texts.push(message.text);
            }
        }
        while let Ok(line) = self.events.try_recv() {
            self.event_lines.push(line);
        }
        self.texts.iter().any(|seen| seen == text)
    }

    async fn leave(self) {
        let _ = self.membership.node.leave().await;
    }
}

/// Whether `text` reaches the member inside `WAIT`.
async fn arrives(member: &mut Member, text: &str) -> bool {
    let started = Instant::now();
    while started.elapsed() < WAIT {
        if member.saw(text) {
            return true;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// The keys of the rows of the roster of `member` that use `nickname`.
async fn keys_named(member: &Member, nickname: &str) -> Vec<String> {
    let json: String = member
        .membership
        .request(|reply| Request::Inspect(Inspect::Peers { reply }))
        .await
        .unwrap_or_default();
    let roster: serde_json::Value = serde_json::from_str(&json).unwrap_or_default();
    let rows: Vec<serde_json::Value> = roster["peers"].as_array().cloned().unwrap_or_default();
    let named = rows
        .iter()
        .filter(|row| row["nickname"].as_str() == Some(nickname));
    named.map(|row| row["key"].to_string()).collect()
}

/// Whether the binding of the nickname has settled at the observer: a holder raised the held event,
/// and the roster of the observer holds exactly one `dup` row, with the same key for `SETTLE_STABLE`. Before
/// that the product allows the first key in, until the proof of the other key binds the name and ends that
/// session (`ProofExchange::admits`, `proof_exchange.rs:240-243`), so a message heard then proves nothing
/// about the end state.
async fn binding_settled(alpha: &mut Member, beta: &mut Member, observer: &Member) -> bool {
    let started = Instant::now();
    // The key of the one `dup` row, and since when it is the only one. A proof can end the session
    // that held the row and leave the other key in its place, with the count still at one: a new
    // key starts the wait again.
    let mut stable: Option<(String, Instant)> = None;
    while started.elapsed() < SETTLE_DEADLINE {
        alpha.saw("");
        beta.saw("");
        let held: bool = alpha
            .event_lines
            .iter()
            .chain(&beta.event_lines)
            .any(|line| line.contains("your nickname dup"));
        let keys: Vec<String> = keys_named(observer, "dup").await;
        match (held, keys.as_slice()) {
            (true, [key]) => {
                let since: Instant = match &stable {
                    Some((kept, since)) if kept == key => *since,
                    _ => {
                        let now = Instant::now();
                        stable = Some((key.clone(), now));
                        now
                    }
                };
                if since.elapsed() >= SETTLE_STABLE {
                    return true;
                }
            }
            _ => stable = None,
        }
        time::sleep(Duration::from_millis(250)).await;
    }
    false
}

/// How many of the 2 holders the observer hears: both holders send in each round, and the observer
/// counts the distinct texts of the first round that reaches it, after `WAIT` more for the other. Call it
/// after [`binding_settled`]: the messages are sent after the binding, not in the window before it.
async fn heard_from_holders(alpha: &mut Member, beta: &mut Member, observer: &mut Member) -> usize {
    for round in 0..ROUNDS {
        let (from_alpha, from_beta) = (
            format!("holder-alpha-{round}"),
            format!("holder-beta-{round}"),
        );
        alpha.broadcast(&from_alpha).await;
        beta.broadcast(&from_beta).await;
        arrives(observer, &from_alpha).await;
        arrives(observer, &from_beta).await;
        // Both are read again after both waits: the first can have come while the second was awaited.
        let first = observer.saw(&from_alpha);
        let second = observer.saw(&from_beta);
        if first || second {
            return usize::from(first) + usize::from(second);
        }
    }
    0
}

#[test]
fn a_second_key_under_a_nickname_is_not_admitted_and_the_two_holders_do_not_see_each_other() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "your nickname dup",
        );
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let mut alpha = Member::create("dup", &relay).await;
        let mut beta = Member::join("dup", &alpha).await;
        let mut observer = Member::join("samenick-obs", &alpha).await;

        let mut meshed = false;
        for round in 0..ROUNDS {
            let text = format!("from-observer-{round}");
            observer.broadcast(&text).await;
            arrives(&mut alpha, &text).await;
            arrives(&mut beta, &text).await;
            // Both are read again after both waits: the first can have come while the second was awaited.
            if alpha.saw(&text) && beta.saw(&text) {
                meshed = true;
                break;
            }
        }
        // The count of the holders heard goes after the binding settles, not in the window where the first
        // key is admitted before the proof of the other key ends it.
        let settled = binding_settled(&mut alpha, &mut beta, &observer).await;
        // The isolation probes go once the mesh is up: a probe sent before the links exist is lost, and its
        // absence would prove nothing.
        alpha.broadcast("from-alpha").await;
        beta.broadcast("from-beta").await;
        let heard = heard_from_holders(&mut alpha, &mut beta, &mut observer).await;
        let beta_saw_alpha = arrives(&mut beta, "from-alpha").await;
        let alpha_saw_beta = arrives(&mut alpha, "from-beta").await;
        // The error event comes from the node that sees the claim of the other key.
        alpha.saw("");
        beta.saw("");
        let lines: Vec<&String> = alpha.event_lines.iter().chain(&beta.event_lines).collect();
        let held_events: usize = lines
            .iter()
            .filter(|line| line.contains("your nickname dup"))
            .count();

        alpha.leave().await;
        beta.leave().await;
        observer.leave().await;

        assert!(
            meshed,
            "the observer never reached both holders in {ROUNDS} rounds: the mesh does not work at all"
        );
        assert!(
            settled,
            "the binding of the nickname did not settle at the observer in {SETTLE_DEADLINE:?}: one `dup` row and the held event"
        );
        assert!(
            !beta_saw_alpha,
            "the gate admitted a second key under the nickname: beta got from-alpha"
        );
        assert!(
            !alpha_saw_beta,
            "the gate admitted a second key under the nickname: alpha got from-beta"
        );
        assert_eq!(
            heard, 1,
            "the observer must hear exactly 1 of the 2 holders of the nickname: 1 key for each nickname"
        );
        assert!(
            held_events >= 1,
            "no member raised the nickname held event: {held_events}"
        );
    });
}

/// With no third member, only the other node of the nickname can refuse a holder. So the held event here shows
/// that a node refuses a claim of its own nickname and says it to the claimant.
#[test]
fn a_holder_of_a_nickname_is_told_by_the_other_holder_with_no_other_member_there() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "Another node uses your nickname dup",
        );
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let mut alpha = Member::create("dup", &relay).await;
        let mut beta = Member::join("dup", &alpha).await;

        let started = Instant::now();
        let mut told = false;
        while !told && started.elapsed() < SETTLE_DEADLINE {
            alpha.saw("");
            beta.saw("");
            told = alpha
                .event_lines
                .iter()
                .chain(&beta.event_lines)
                .any(|line| line.contains("Another node uses your nickname dup"));
            time::sleep(Duration::from_millis(250)).await;
        }

        alpha.leave().await;
        beta.leave().await;

        assert!(
            told,
            "no holder was told in {SETTLE_DEADLINE:?} that the other node uses its nickname"
        );
    });
}
