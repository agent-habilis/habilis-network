//! Two real habilis-network nodes, one loopback mesh, one rollback match.
//!
//! Everything above this is exercised against fakes; this is the only test
//! that puts the whole stack together — real mesh formation, real
//! `send_app` unicast, real `on_app_frame` — and shows a match actually
//! being played over it.
//!
//! `LookupOpts::loopback()` makes zero external network calls (no relay, no
//! mDNS, no DHT; peers find each other on a seed-derived loopback port
//! ladder), so this runs offline and in CI.

#![cfg(feature = "host")]

use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, SilentSink,
};
use habilis_network::ops;
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{
    AppFrameParams, AppTag, AuthorKey, LookupOpts, MessageBody, Nickname,
};
use habilis_network::runtime::{
    EventLoopConfig, Node, SetupKind, SetupParams, SignalHandling, derive_topic_mesh_with,
    setup_mesh,
};
use serde::{Deserialize, Serialize};

use habilis_network_netplay::{
    Body, Config, Event, Lobby, MeshTransport, Outbound, P2PSession, ROLLBACK_TAG, Request,
    RollbackDriver, RollbackError, SessionState, Tick, Transport,
};

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{process, thread};
use tokio::time;
use tokio::time::Instant;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
struct Input(i32);

#[derive(Debug, Clone, Default, PartialEq, Eq, Copy)]
struct State {
    value: i64,
    frame: i32,
}

#[derive(Debug)]
struct Game;

impl Config for Game {
    type Input = Input;
    type State = State;
    // The peer's signed public key. Never the nickname — the protocol
    // treats those as cosmetic and non-unique.
    type Address = AuthorKey;
}

/// One player: a node, its transport, and the state its requests drive.
struct Player {
    node: Node<RollbackDriver<Game>>,
    transport: Option<MeshTransport<Game>>,
    lobby: Option<Lobby>,
    session: Option<P2PSession<Game, MeshTransport<Game>>>,
    state: State,
    nick: Nickname,
    desynced: bool,
}

/// The config of one loopback node that joins the mesh of `topic` as `nick`.
async fn node_config(topic: &str, nick: &str) -> EventLoopConfig {
    let mesh =
        derive_topic_mesh_with(topic, LookupOpts::loopback()).expect("derive a loopback mesh");
    let author = Nickname::try_new(nick).expect("valid nickname");
    let kind = SetupKind::Topic {
        mesh,
        topic_string: topic.to_owned(),
    };
    setup_mesh(
        kind,
        SetupParams::new(author, SilentSink::default()).max_connections(16),
    )
    .await
    .expect("setup_mesh on a loopback mesh must not touch the network")
}

async fn spawn(topic: &str, nick: &str) -> Player {
    let author = Nickname::try_new(nick).expect("valid nickname");
    let config = node_config(topic, nick).await;

    let (driver, pending): (RollbackDriver<Game>, _) = RollbackDriver::new();
    let node: Node<RollbackDriver<Game>> = Node::spawn(config, driver, None, SignalHandling::Leave);
    let transport = pending.connect(node.sender());

    Player {
        node,
        transport: Some(transport),
        lobby: None,
        session: None,
        state: State::default(),
        nick: author,
        desynced: false,
    }
}

impl Player {
    fn checksum(state: &State) -> u128 {
        u128::from(state.value.cast_unsigned()) ^ (u128::from(state.frame.cast_unsigned()) << 64)
    }

    fn handle(&mut self, request: Request<Game>) {
        match request {
            Request::SaveState { cell, frame } => {
                cell.save(frame, self.state, Some(Self::checksum(&self.state)));
            }
            Request::LoadState { cell } => {
                self.state = cell.load().expect("the session only loads frames it saved");
            }
            Request::AdvanceFrame { inputs } => {
                let sum: i64 = inputs.iter().map(|(input, _)| i64::from(input.0)).sum();
                self.state.value += sum;
                self.state.frame += 1;
            }
            _ => unreachable!("a request this test does not expect"),
        }
    }

    /// Announce ourselves and fold in whatever has arrived.
    ///
    /// `tick` throttles the announcement to the cadence a real consumer
    /// uses (`examples/light-cycles` sends one every 10 frames). Announcing
    /// on *every* pass is not merely wasteful: at one per 10ms each one
    /// fans out a `send_app` per roster member through the node's session
    /// channel, and the event loop spends its time draining that instead of
    /// running the maintenance arms underneath it — including the reclaim
    /// tick that re-grafts a dropped rendezvous link. The mesh then forms
    /// late or not at all, which is a flake in the test rig rather than
    /// anything a consumer would hit.
    fn pump_lobby(&mut self, tick: usize) {
        let Some(transport) = &self.transport else {
            return;
        };
        // The lobby cannot exist until the event loop has told us who we are.
        if self.lobby.is_none() {
            let Some(pubkey) = transport.local_pubkey() else {
                return;
            };
            self.lobby = Some(Lobby::new(pubkey, self.nick.clone()));
        }
        let lobby = self.lobby.as_mut().expect("just ensured");
        for (pubkey, raw) in transport.drain_lobby() {
            lobby.on_message(&pubkey, &raw, Tick::new(tick as u64));
        }
        if tick.is_multiple_of(10) {
            transport.broadcast_lobby(&lobby.presence());
        }
    }

    /// Once the lobby has agreed a match, build the session.
    fn start_session_if_agreed(&mut self) {
        if self.session.is_some() {
            return;
        }
        let (Some(lobby), Some(_)) = (&self.lobby, &self.transport) else {
            return;
        };
        let Some(agreed) = lobby.started() else {
            return;
        };
        let players = agreed.players.clone();
        let local_handle = agreed.local_handle;
        let session_id = agreed.session_id;
        let transport = self.transport.take().expect("checked above");
        self.session = Some(
            P2PSession::new(
                players,
                local_handle,
                transport,
                8,
                2,
                // Scoped to this match, so a straggler from a previous one
                // cannot be mistaken for live input.
                u32::try_from(session_id.get() & 0xffff_ffff).unwrap_or(1),
            )
            .expect("the handle came from our own player list"),
        );
    }

    /// One frame of the real loop.
    fn tick(&mut self, tick: usize) {
        let Some(session) = &mut self.session else {
            return;
        };
        session.poll_remote_peers();
        for event in session.drain_events() {
            if matches!(event, Event::Desync { .. }) {
                self.desynced = true;
            }
        }
        if session.state() != SessionState::Running {
            return;
        }
        let value = i32::try_from(tick % 5).expect("small");
        if session.add_local_input(Input(value)).is_err() {
            return;
        }
        let requests = match session.advance_frame() {
            Ok(requests) => requests,
            // Normal: the peer is behind, or we are yielding pace.
            Err(RollbackError::PredictionLimit) => return,
            Err(
                error @ (RollbackError::InvalidPlayer(_)
                | RollbackError::MissingLocalInput
                | RollbackError::Desync { .. }
                | RollbackError::WindowTooLong { .. }),
            ) => panic!("unexpected session error: {error}"),
            Err(other) => panic!("unexpected session error: {other}"),
        };
        for request in requests {
            self.handle(request);
        }
        self.session
            .as_mut()
            .expect("the session cannot vanish mid-tick")
            .publish_checksum();
    }
}

/// Polls `condition` until true or `timeout` elapses, pumping both players.
async fn drive(
    players: &mut [Player],
    timeout: Duration,
    mut condition: impl FnMut(&[Player]) -> bool,
) -> bool {
    let deadline = Instant::now() + timeout;
    let mut tick = 0;
    loop {
        for player in players.iter_mut() {
            player.pump_lobby(tick);
            player.start_session_if_agreed();
            player.tick(tick);
        }
        tick += 1;
        if condition(players) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn two_peers_play_a_match_over_a_loopback_mesh() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(
        guard,
        thread::available_parallelism().map_or(1, usize::from),
        async {
            let topic = format!("habilis-network-netplay-loopback-{}", process::id());

            let mut players = vec![spawn(&topic, "alice").await, spawn(&topic, "bob").await];

            // 1. The mesh forms and both peers see each other in the lobby.
            let met: bool = drive(&mut players, Duration::from_secs(30), |players| {
                players.iter().all(|player| {
                    player
                        .lobby
                        .as_ref()
                        .is_some_and(|lobby| lobby.present().count() >= 2)
                })
            })
            .await;
            assert!(met, "the two peers never found each other in the lobby");

            // 2. One of them starts the match. The other adopts it off the wire.
            let lobby = players[0].lobby.as_mut().expect("alice has a lobby");
            let start = lobby.propose().expect("two distinct players are present");
            players[0]
                .transport
                .as_ref()
                .expect("alice still holds her transport")
                .broadcast_lobby(&start);

            // 3. Both build a session and complete the rollback handshake.
            let running: bool = drive(&mut players, Duration::from_secs(30), |players| {
                players.iter().all(|player| {
                    player
                        .session
                        .as_ref()
                        .is_some_and(|session| session.state() == SessionState::Running)
                })
            })
            .await;
            assert!(running, "the rollback handshake never completed");

            // 4. And they actually play.
            let played = drive(&mut players, Duration::from_secs(30), |players| {
                players.iter().all(|player| player.state.frame >= 30)
            })
            .await;
            let frame_numbers: Vec<_> = players.iter().map(|player| player.state.frame).collect();
            assert!(played, "frames did not advance: {frame_numbers:?}");

            // The claim under test: both peers, having exchanged only inputs,
            // independently agree on the state — and say so via checksums.
            assert!(
                players.iter().all(|player| !player.desynced),
                "a peer reported a checksum mismatch"
            );

            let frames: Vec<i32> = players.iter().map(|player| player.state.frame).collect();
            let lowest = *frames.iter().min().expect("two players");
            let highest = *frames.iter().max().expect("two players");
            assert!(
                highest - lowest <= 16,
                "peers drifted apart instead of pacing together: {frames:?}"
            );

            // Leave, rather than letting the runtime drop these mid-flight.
            // `iroh-gossip`'s actor loop `expect`s on its `JoinSet`, so a task
            // cancelled by runtime shutdown panics ("connection task panicked")
            // and fails an otherwise passing test.
            for player in players {
                player.node.leave().await.expect("leave the mesh cleanly");
            }
        },
    );
}

/// Folds the `SyncRequest` tokens that each bob received into `tokens`. Player 0 is alice, so the
/// bob of slot `n` is player `n + 1`.
fn collect_tokens(players: &[Player], tokens: &mut [Vec<u32>; 2]) {
    let slots = tokens.iter_mut().enumerate();
    for (slot, got) in slots {
        let mut inbox = players[slot + 1]
            .transport
            .clone()
            .expect("a bob has his transport");
        for (_, message) in inbox.receive_all() {
            if let Body::SyncRequest { token } = message.body {
                got.push(token);
            }
        }
    }
}

/// A rollback packet is addressed to a key, so the key it names gets it and the other key does
/// not.
#[test]
fn a_packet_to_one_key_reaches_that_key_only() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(
        guard,
        thread::available_parallelism().map_or(1, usize::from),
        async {
            let topic = format!("habilis-network-netplay-keys-{}", process::id());
            let mut players = vec![
                spawn(&topic, "alice").await,
                spawn(&topic, "bob").await,
                spawn(&topic, "carol").await,
            ];

            let members_of = |group: &[Player]| -> Vec<AuthorKey> {
                let transport = group[0]
                    .transport
                    .as_ref()
                    .expect("alice has her transport");
                let peers = transport.known_peers();
                peers
                    .filter(|(_, nickname)| matches!(nickname.as_str(), "bob" | "carol"))
                    .map(|(pubkey, _)| pubkey)
                    .collect()
            };
            let heard: bool = drive(&mut players, Duration::from_secs(30), |players| {
                members_of(players).len() >= 2
            })
            .await;
            assert!(heard, "alice never heard from both peers");

            // The token names the key that the packet is for: 1 for bob, 2 for carol.
            // Alice heard from both keys, but the PeerInfo of one can still be on its way. The
            // engine then refuses the send, and the rollback layer resends a lost packet. So this
            // test resends too, until each key has its packet.
            let send_token = |group: &[Player], bob: usize, token: u32| {
                let to = group[bob]
                    .transport
                    .as_ref()
                    .and_then(MeshTransport::local_pubkey)
                    .expect("a bob that alice heard from has a key");
                let payload =
                    format!(r#"{{"magic":7,"body":{{"SyncRequest":{{"token":{token}}}}}}}"#);
                group[0]
                    .node
                    .sender()
                    .try_send(Outbound::Rollback { to, payload })
                    .expect("the outbound queue has room");
            };
            let mut tokens: [Vec<u32>; 2] = [Vec::new(), Vec::new()];
            let mut passes = 0_u32;
            let delivered: bool = drive(&mut players, Duration::from_secs(20), |players| {
                if passes.is_multiple_of(25) {
                    let slots = tokens.iter().enumerate();
                    for (slot, got) in slots {
                        if got.is_empty() {
                            send_token(players, slot + 1, u32::try_from(slot + 1).expect("small"));
                        }
                    }
                }
                passes += 1;
                collect_tokens(players, &mut tokens);
                tokens.iter().all(|got| !got.is_empty())
            })
            .await;
            assert!(delivered, "a key got no packet: {tokens:?}");

            // A packet for the wrong key would arrive late, so keep listening before the check.
            drive(&mut players, Duration::from_secs(2), |players| {
                collect_tokens(players, &mut tokens);
                false
            })
            .await;
            let slots = tokens.iter().enumerate();
            for (slot, got) in slots {
                let own = u32::try_from(slot + 1).expect("small");
                assert!(
                    got.iter().all(|token| *token == own),
                    "each key must get only the packet that names it: {tokens:?}"
                );
            }

            for player in players {
                player.node.leave().await.expect("leave the mesh cleanly");
            }
        },
    );
}

/// A driver that, on the first frame the engine gives it, also gives its inner driver two frames
/// that it builds itself: a rollback frame for another key, and one for our own key. The engine
/// builds the `HandlerCtx`, so a frame of the real mesh is the trigger.
struct Probe {
    inner: RollbackDriver<Game>,
    // the test reads the flag while the node task sets it
    injected: Arc<AtomicBool>,
}

#[habilis_network::async_trait]
impl NodeApp for Probe {
    fn classify(&self, message: &Authored) -> AppClass {
        self.inner.classify(message)
    }

    async fn on_app_frame(
        &mut self,
        frame: InboundApp<'_>,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) -> bool {
        if !self.injected.load(Ordering::SeqCst) {
            // A nickname is a label, so another key can use the nickname of this node.
            let twin = AuthorKey::from([9; 32]);
            for (to, token) in [(twin, 1_u32), (context.our_pubkey, 2)] {
                let tag = AppTag::try_new(ROLLBACK_TAG).expect("a valid tag");
                let payload =
                    format!(r#"{{"magic":7,"body":{{"SyncRequest":{{"token":{token}}}}}}}"#);
                let body = MessageBody::try_new(&payload).expect("a valid body");
                let params = AppFrameParams::new(tag, Some(to), None, body);
                let built = ops::app_frame(state, context, self, params);
                let sent = built.expect("the frame is built").authored();
                let mut copy = frame.clone();
                copy.message = &sent;
                self.inner.on_app_frame(copy, state, context).await;
            }
            // A frame of the tag that the first version of the wire used: no longer ours, so it is not classified valid and nothing files it.
            let old = AppTag::try_new("rb_input").expect("a valid tag");
            let payload = r#"{"magic":7,"body":{"SyncRequest":{"token":3}}}"#;
            let body = MessageBody::try_new(payload).expect("a valid body");
            let params = AppFrameParams::new(old, Some(context.our_pubkey), None, body);
            let sent = ops::app_frame(state, context, self, params)
                .expect("the frame is built")
                .authored();
            assert_eq!(
                self.inner.classify(&sent),
                AppClass::NONE,
                "a frame of the old tag is not ours"
            );
            let mut copy = frame.clone();
            copy.message = &sent;
            self.inner.on_app_frame(copy, state, context).await;
            self.injected.store(true, Ordering::SeqCst);
        }
        self.inner.on_app_frame(frame, state, context).await
    }
}

#[habilis_network::async_trait]
impl NodeDriver for Probe {
    type Session = Outbound;
    type Http = ();
    type Ipc = serde_json::Value;

    async fn on_startup(&mut self, state: &mut EventLoopState, context: &HandlerCtx<'_>) {
        self.inner.on_startup(state, context).await;
    }

    async fn handle_session(
        &mut self,
        request: Outbound,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) -> bool {
        self.inner.handle_session(request, state, context).await
    }
}

/// The engine gives the app a directed frame that is for another key, because a relay forwards
/// it and does not filter by recipient. A nickname is a label, so that other key can be a twin of this node. The driver
/// must act only on a frame for its own key: a packet for the twin must not reach our session.
#[test]
fn a_rollback_frame_for_another_key_does_not_reach_our_session() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(
        guard,
        thread::available_parallelism().map_or(1, usize::from),
        async {
            let topic = format!("habilis-network-netplay-recipient-{}", process::id());
            let mut players = vec![spawn(&topic, "alice").await];

            let (inner, pending): (RollbackDriver<Game>, _) = RollbackDriver::new();
            // the test and the node task share the flag
            let injected = Arc::new(AtomicBool::new(false));
            let probe = Probe {
                inner,
                injected: Arc::clone(&injected),
            };
            let config = node_config(&topic, "bob").await;
            let node = Node::spawn(config, probe, None, SignalHandling::Leave);
            let mut inbox = pending.connect(node.sender());

            // Alice sends her presence to each peer she knows, so a frame reaches bob.
            let met: bool = drive(&mut players, Duration::from_secs(30), |_| {
                injected.load(Ordering::SeqCst)
            })
            .await;
            assert!(met, "bob never got a frame from alice");

            let mut tokens: Vec<u32> = Vec::new();
            for (_, message) in inbox.receive_all() {
                if let Body::SyncRequest { token } = message.body {
                    tokens.push(token);
                }
            }
            assert_eq!(
                tokens,
                [2],
                "only the frame for our own key reaches the session"
            );

            node.leave().await.expect("leave the mesh cleanly");
            for player in players {
                player.node.leave().await.expect("leave the mesh cleanly");
            }
        },
    );
}

/// The directory that maps a key to a nickname grows with each key that the node hears from, and a
/// peer that restarts brings a new key. A key that leaves the mesh must leave the directory.
#[test]
fn a_peer_that_leaves_is_dropped_from_the_known_peers() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(
        guard,
        thread::available_parallelism().map_or(1, usize::from),
        async {
            let topic = format!("habilis-network-netplay-leaver-{}", process::id());
            let mut players = vec![
                spawn(&topic, "alice").await,
                spawn(&topic, "bob").await,
                spawn(&topic, "carol").await,
            ];

            let known = |group: &[Player]| -> Vec<String> {
                let transport = group[0]
                    .transport
                    .as_ref()
                    .expect("alice has her transport");
                let peers = transport.known_peers();
                let mut names: Vec<String> = peers
                    .map(|(_, nickname)| nickname.as_str().to_owned())
                    .collect();
                names.sort();
                names
            };
            let heard: bool = drive(&mut players, Duration::from_secs(30), |players| {
                known(players).len() >= 2
            })
            .await;
            assert!(heard, "alice never heard from bob and carol");

            let bob = players.remove(1);
            bob.node.leave().await.expect("leave the mesh cleanly");

            let dropped: bool = drive(&mut players, Duration::from_secs(20), |players| {
                known(players) == ["carol"]
            })
            .await;
            assert!(
                dropped,
                "alice still knows a peer that left: {:?}",
                known(&players)
            );

            for player in players {
                player.node.leave().await.expect("leave the mesh cleanly");
            }
        },
    );
}
