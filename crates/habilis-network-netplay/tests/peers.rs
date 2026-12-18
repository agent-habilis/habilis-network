//! Two and four peers over a deliberately hostile in-memory transport.
//!
//! The point is not that the happy path works — it is that the protocol
//! survives what a real network does: dropping packets, delivering them out
//! of order, delivering them twice, and delaying them. Each of those is
//! injectable here and deterministic, so a failure reproduces exactly rather
//! than once a week on someone's flaky wifi.
//!
//! Every peer runs in the same process against a shared mailbox. That is the
//! *only* thing faked; the protocol, the rollback engine and the session are
//! the real ones.

use std::collections::HashMap;
use std::rc::Rc;

use habilis_network_netplay::{
    Body, Config, Event, Message, P2PSession, PlayerHandle, Request, RollbackError, SessionState,
    Transport,
};
use serde::{Deserialize, Serialize};

use std::iter::Enumerate;
use std::{cell, mem, slice};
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
    type Address = usize;
}

/// A deterministic pseudo-random source, so "random" loss is reproducible.
/// Portable by construction — the same reason the light-cycles example rolls
/// its own rather than using `rand`.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut word = self.0;
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        word ^ (word >> 31)
    }

    /// True with probability `percent`/100.
    fn chance(&mut self, percent: u64) -> bool {
        percent > 0 && self.next() % 100 < percent
    }
}

/// How badly the network should misbehave.
#[derive(Clone, Copy, Default)]
struct Impairment {
    /// Percent chance a packet is thrown away outright.
    drop: u64,
    /// Percent chance a packet is delivered twice.
    duplicate: u64,
    /// Percent chance a packet is held back and released later, arriving
    /// after packets sent behind it.
    reorder: u64,
}

/// One shared mailbox every peer sends into and reads out of.
#[derive(Default)]
struct Network {
    /// Addressee -> packets waiting.
    inboxes: HashMap<usize, Vec<(usize, Message<Input>)>>,
    /// Packets held back to be delivered later, out of order.
    delayed: Vec<(usize, usize, Message<Input>)>,
    impairment: Impairment,
    rng_state: u64,
    /// The frames of every input packet that a peer sent, by sender: what went on the wire, before loss.
    sent_frames: HashMap<usize, Vec<i32>>,
}

impl Network {
    fn deliver(&mut self, from: usize, to: usize, message: Message<Input>) {
        if let Body::Input(packet) = &message.body {
            let first = packet.start_frame.get();
            let frames = self.sent_frames.entry(from).or_default();
            frames.extend((first..).zip(&packet.inputs).map(|(frame, _)| frame));
        }
        let mut generator = Rng(self.rng_state);
        let dropped = generator.chance(self.impairment.drop);
        let duplicated = generator.chance(self.impairment.duplicate);
        let delayed = generator.chance(self.impairment.reorder);
        self.rng_state = generator.0;

        if dropped {
            return;
        }
        if delayed {
            self.delayed.push((from, to, message));
            return;
        }
        let inbox = self.inboxes.entry(to).or_default();
        inbox.push((from, message.clone()));
        if duplicated {
            inbox.push((from, message));
        }
    }

    /// Release everything held back, ahead of anything sent since — which is
    /// what makes the delivery order wrong.
    fn flush_delayed(&mut self) {
        for (from, to, message) in mem::take(&mut self.delayed) {
            self.inboxes.entry(to).or_default().push((from, message));
        }
    }

    fn take(&mut self, address: usize) -> Vec<(usize, Message<Input>)> {
        self.inboxes.remove(&address).unwrap_or_default()
    }
}

/// One peer's view of the shared network.
struct Wire {
    address: usize,
    net: Rc<cell::RefCell<Network>>,
}

impl Transport<Game> for Wire {
    fn send_to(&mut self, message: &Message<Input>, address: &usize) {
        self.net
            .borrow_mut()
            .deliver(self.address, *address, message.clone());
    }

    fn receive_all(&mut self) -> Vec<(usize, Message<Input>)> {
        self.net.borrow_mut().take(self.address)
    }
}

/// A peer: its session plus the state its requests drive.
struct Peer {
    session: P2PSession<Game, Wire>,
    state: State,
    desynced: bool,
}

impl Peer {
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
}

/// Build `count` peers on one network, with the given impairment.
fn build(count: usize, impairment: Impairment) -> (Rc<cell::RefCell<Network>>, Vec<Peer>) {
    build_with_window(count, impairment, 8)
}

/// [`build`] with a prediction window of `max_prediction` frames.
fn build_with_window(
    count: usize,
    impairment: Impairment,
    max_prediction: usize,
) -> (Rc<cell::RefCell<Network>>, Vec<Peer>) {
    let net = Rc::new(cell::RefCell::new(Network {
        impairment,
        rng_state: 0x1234_5678,
        ..Network::default()
    }));
    let addrs: Vec<usize> = (0..count).collect();

    let peers = (0..count)
        .map(|handle| {
            let wire = Wire {
                address: addrs[handle],
                net: Rc::clone(&net),
            };
            Peer {
                session: P2PSession::new(
                    addrs.clone(),
                    PlayerHandle::new(handle),
                    wire,
                    max_prediction,
                    0,
                    // A distinct nonce per peer, as a real session would.
                    0xa000 + u32::try_from(handle).expect("handle fits"),
                )
                .expect("handle is in range"),
                state: State::default(),
                desynced: false,
            }
        })
        .collect();
    (net, peers)
}

/// Run `ticks` of the frame loop across every peer.
fn run(net: &Rc<cell::RefCell<Network>>, peers: &mut [Peer], ticks: usize) {
    for tick in 0..ticks {
        for (handle, peer) in peers.iter_mut().enumerate() {
            peer.session.poll_remote_peers();
            for event in peer.session.drain_events() {
                if let Event::Desync { .. } = event {
                    peer.desynced = true;
                }
            }
            if peer.session.state() != SessionState::Running {
                continue;
            }
            // A distinct, frame-varying input per player so a misattributed
            // packet shows up as a wrong total rather than passing by luck.
            let value =
                i32::try_from(tick % 7).expect("small") + i32::try_from(handle).expect("small");
            if peer.session.add_local_input(Input(value)).is_err() {
                continue;
            }
            match peer.session.advance_frame() {
                Ok(requests) => {
                    for request in requests {
                        peer.handle(request);
                    }
                    peer.session.publish_checksum();
                }
                // The peer is behind, or we are deliberately yielding.
                Err(RollbackError::PredictionLimit) => {}
                Err(
                    error @ (RollbackError::InvalidPlayer(_)
                    | RollbackError::MissingLocalInput
                    | RollbackError::Desync { .. }
                    | RollbackError::WindowTooLong { .. }),
                ) => panic!("unexpected session error: {error}"),
                Err(other) => panic!("unexpected session error: {other}"),
            }
        }
        net.borrow_mut().flush_delayed();
    }
}

#[test]
fn two_peers_synchronize_before_either_starts() {
    let (net, mut peers) = build(2, Impairment::default());
    assert!(
        peers
            .iter()
            .all(|peer| peer.session.state() == SessionState::Synchronizing),
        "two peers synchronize before either starts"
    );

    run(&net, &mut peers, 40);

    assert!(
        peers
            .iter()
            .all(|peer| peer.session.state() == SessionState::Running),
        "the handshake must complete on both sides"
    );
    assert!(
        peers.iter().all(|peer| peer.state.frame > 0),
        "and only then does anyone simulate"
    );
}

#[test]
fn two_peers_converge_on_a_clean_link() {
    let (net, mut peers) = build(2, Impairment::default());
    run(&net, &mut peers, 200);
    assert_converged(&peers);
}

#[test]
fn two_peers_converge_through_packet_loss() {
    let (net, mut peers) = build(
        2,
        Impairment {
            drop: 30,
            ..Impairment::default()
        },
    );
    run(&net, &mut peers, 400);
    assert_converged(&peers);
}

#[test]
fn two_peers_converge_through_duplication_and_reordering() {
    let (net, mut peers) = build(
        2,
        Impairment {
            duplicate: 25,
            reorder: 25,
            ..Impairment::default()
        },
    );
    run(&net, &mut peers, 400);
    assert_converged(&peers);
}

#[test]
fn four_peers_converge_under_everything_at_once() {
    let (net, mut peers) = build(
        4,
        Impairment {
            drop: 20,
            duplicate: 20,
            reorder: 20,
        },
    );
    run(&net, &mut peers, 500);
    assert_converged(&peers);
}

/// Every peer that got as far as frame N must agree about frame N.
///
/// Comparing final states directly would be wrong — peers legitimately sit
/// at different frames, since one may be mid-stall while another advances.
/// What must hold is that nobody reported a desync and the peers' progress
/// is within the prediction window of each other.
fn assert_converged(peers: &[Peer]) {
    assert!(
        peers.iter().all(|peer| !peer.desynced),
        "a peer reported a checksum mismatch"
    );
    assert!(
        peers
            .iter()
            .all(|peer| peer.session.state() == SessionState::Running),
        "every peer should still be connected"
    );

    let frames: Vec<i32> = peers.iter().map(|peer| peer.state.frame).collect();
    let lowest = *frames.iter().min().expect("at least one peer");
    let highest = *frames.iter().max().expect("at least one peer");
    assert!(lowest > 0, "no peer made progress; frames were {frames:?}");
    assert!(
        highest - lowest <= 16,
        "peers drifted apart instead of pacing together: {frames:?}"
    );
}

/// With no prediction a frame runs only when every player's input for it is in, so each peer must file
/// and send its own input for a frame before it can have the others': two real sessions that wait for
/// each other's first input before sending their own never leave frame 0.
#[test]
fn two_peers_with_no_prediction_run_in_lockstep() {
    let (net, mut peers) = build_with_window(2, Impairment::default(), 0);

    run(&net, &mut peers, 200);

    let frames: Vec<i32> = peers.iter().map(|peer| peer.state.frame).collect();
    assert!(
        frames.iter().all(|frame| *frame > 20),
        "both peers get past frame 20 with a window of 0, got {frames:?}"
    );
    assert_converged(&peers);
}

/// Sending the local input before the prediction gate must not move the frame it is sent at: with a
/// window, each peer's input for frame N goes out once, as frame N, and the frames sent are the frames
/// simulated, in order.
#[test]
fn the_frames_a_peer_sends_are_the_frames_it_simulates_in_order() {
    let (net, mut peers) = build(2, Impairment::default());

    run(&net, &mut peers, 120);

    let indexed_peers: Enumerate<slice::Iter<'_, Peer>> = peers.iter().enumerate();
    for (handle, peer) in indexed_peers {
        let network = net.borrow();
        let sent: &[i32] = network.sent_frames.get(&handle).map_or(&[], Vec::as_slice);
        let mut once: Vec<i32> = sent.to_vec();
        once.dedup();
        let highest: i32 = once.iter().copied().max().unwrap_or(-1);
        assert!(
            highest >= peer.state.frame - 2,
            "peer {handle} sent the frames it simulated, bar the one that waits for the next poll"
        );
        assert!(
            once.windows(2).all(|pair| pair[1] >= pair[0]),
            "peer {handle} sent its frames in order"
        );
    }
}
