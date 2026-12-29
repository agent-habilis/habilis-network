//! The session a game actually drives.
//!
//! Owns the rollback engine and one [`PeerProtocol`] per remote player, and
//! is the only place that touches the [`Transport`].
//!
//! The frame loop is:
//!
//! ```ignore
//! session.poll_remote_peers();              // drain the transport
//! for event in session.drain_events() { ... }
//! if session.state() != SessionState::Running { continue; }
//! session.add_local_input(my_input())?;
//! match session.advance_frame() {
//!     Ok(requests) => for request in requests { fulfil(request) },
//!     // Not a failure — the peer is behind. Render again and retry.
//!     Err(RollbackError::PredictionLimit) => {}
//!     Err(other) => return Err(other),
//! }
//! ```

use crate::config::Config;
use crate::event::Event;
use crate::frame::Frame;
use crate::input_queue::QUEUE_LEN;
use crate::peer_protocol::{PeerEvent, PeerProtocol, PeerState};
use crate::player_handle::PlayerHandle;
use crate::request::Request;
use crate::rollback_error::RollbackError;
use crate::session_state::SessionState;
use crate::sync::Sync;
use crate::transport::{Message, Transport};

use std::{fmt, mem};
/// A peer-to-peer rollback session.
///
/// # Examples
///
/// A new session waits until its peers have synchronized.
///
/// ```
/// use habilis_network_netplay::{P2PSession, PlayerHandle, SessionState};
///
/// use habilis_network_netplay::Config;
///
/// struct Game;
///
/// impl Config for Game {
///     type Input = u8;
///     type State = u32;
///     type Address = u8;
/// }
///
/// use habilis_network_netplay::{Message, Transport};
///
/// struct Silent;
///
/// impl Transport<Game> for Silent {
///     fn send_to(&mut self, _message: &Message<u8>, _address: &u8) {}
///
///     fn receive_all(&mut self) -> Vec<(u8, Message<u8>)> {
///         Vec::new()
///     }
/// }
///
/// let session = P2PSession::new(vec![1, 2], PlayerHandle::new(0), Silent, 8, 0, 42).expect("a session");
/// assert!(session.state() == SessionState::Synchronizing);
/// ```
#[derive(Clone)]
pub struct P2PSession<T: Config, Link: Transport<T>> {
    sync: Sync<T>,
    peers: Vec<PeerProtocol<T>>,
    transport: Link,
    local_handle: PlayerHandle,
    state: SessionState,
    events: Vec<Event<T::Address>>,
    /// Frames to skip so peers can catch up, from `TimeSync`.
    skip_frames: u32,
    /// Last frame we told peers a checksum for.
    last_checksum_frame: Frame,
    /// This frame's local input, held until the frame actually advances.
    ///
    /// Buffered rather than filed on receipt because `advance_frame` can
    /// legitimately decline to advance — the prediction window is full, or
    /// we are yielding pace to a peer — and the caller will then supply
    /// input for the *same* frame again next tick. Filing on receipt would
    /// add that frame twice.
    local_input: Option<T::Input>,
    /// The frame whose local input is filed and sent already, so a retried frame files it once.
    filed_at: Option<Frame>,
    /// Packets received for an address this match has no peer for. A session
    /// that never leaves `Synchronizing` while the transport is busy is
    /// either this or a nonce mismatch, and the two look identical from
    /// outside. Diagnostic only — nothing reads it but the log.
    unaddressed_drops: u64,
}

impl<T: Config, Link: Transport<T>> fmt::Debug for P2PSession<T, Link> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("P2PSession");
        debug
            .field("state", &self.state)
            .field("local_handle", &self.local_handle);
        debug
            .field("peers", &self.peers)
            .field("sync", &self.sync)
            .finish_non_exhaustive()
    }
}

impl<T: Config, Link: Transport<T>> P2PSession<T, Link> {
    /// Build a session.
    ///
    /// `players` is every participant's address **in handle order**, and
    /// every peer in the match must construct it with the identical list —
    /// handles are positional, so a disagreement files inputs against the
    /// wrong player. Sorting the roster by address is the usual way to get
    /// that for free.
    ///
    /// `magic` scopes this session's packets; peers that pick different
    /// values is fine and expected, but reusing one across matches is not
    /// (see [`Message::magic`]).
    ///
    /// # Errors
    /// [`RollbackError::InvalidPlayer`] if `local_handle` is not a valid
    /// index into `players`, or [`RollbackError::WindowTooLong`] if `input_delay` and
    /// `max_prediction` together do not fit the ring of inputs that each player keeps.
    pub fn new(
        players: Vec<T::Address>,
        local_handle: PlayerHandle,
        transport: Link,
        max_prediction: usize,
        input_delay: usize,
        magic: u32,
    ) -> Result<Self, RollbackError> {
        if local_handle.index() >= players.len() {
            return Err(RollbackError::InvalidPlayer(local_handle));
        }
        if input_delay.saturating_add(max_prediction) >= QUEUE_LEN {
            return Err(RollbackError::WindowTooLong {
                input_delay,
                max_prediction,
            });
        }
        let num_players = players.len();
        tracing::debug!(
            local_handle = local_handle.index(),
            num_players,
            magic,
            input_delay,
            max_prediction,
            "session built, synchronizing"
        );
        let handles = players
            .into_iter()
            .enumerate()
            .map(|(index, address)| (PlayerHandle::new(index), address));
        let peers: Vec<PeerProtocol<T>> = handles
            .filter(|(handle, _)| *handle != local_handle)
            .map(|(handle, address)| PeerProtocol::new(address, handle, magic))
            .collect();
        Ok(Self {
            sync: Sync::new(num_players, max_prediction, input_delay, local_handle),
            peers,
            transport,
            local_handle,
            state: SessionState::Synchronizing,
            events: Vec::new(),
            skip_frames: 0,
            last_checksum_frame: Frame::NULL,
            local_input: None,
            filed_at: None,
            unaddressed_drops: 0,
        })
    }

    /// Whether the match has started. Frames must not be advanced until this
    /// is [`SessionState::Running`].
    #[must_use]
    pub fn state(&self) -> SessionState {
        self.state
    }

    /// The frame the simulation is at.
    #[must_use]
    pub fn current_frame(&self) -> Frame {
        self.sync.current_frame()
    }

    /// Take everything that has happened since the last call.
    pub fn drain_events(&mut self) -> impl Iterator<Item = Event<T::Address>> {
        mem::take(&mut self.events).into_iter()
    }

    /// Drain the transport, apply what arrived, and send what is due.
    ///
    /// Call once per frame, before advancing. Cheap when nothing has
    /// arrived.
    pub fn poll_remote_peers(&mut self) {
        let current = self.sync.current_frame();
        let mut replies: Vec<(T::Address, Message<T::Input>)> = Vec::new();

        let mut unaddressed = 0u32;
        for (address, message) in self.transport.receive_all() {
            let Some(peer) = self.peers.iter_mut().find(|peer| peer.address == address) else {
                // Not a participant in this match. Counted rather than
                // ignored: if the roster's addresses and the transport's
                // disagree, *every* packet lands here and the session sits in
                // `Synchronizing` while traffic flows both ways.
                unaddressed = unaddressed.saturating_add(1);
                continue;
            };
            let handle = peer.handle;
            let mut peer_replies = Vec::new();
            let (inputs, events) = peer.on_message(&message, &mut peer_replies);
            replies.extend(
                peer_replies
                    .into_iter()
                    .map(|reply| (address.clone(), reply)),
            );

            for (frame, input) in inputs {
                // An out-of-range handle is impossible here — handles come
                // from our own construction — so this cannot fail.
                // The peer protocol took the frame up as the next one it needs, so the queue files it; a refusal here would be an input
                // that was acked and is lost.
                let filed = self.sync.add_remote_input(handle, frame, input);
                debug_assert!(
                    filed.is_ok_and(|filed| filed != Frame::NULL),
                    "an input that the peer protocol took up is filed"
                );
            }
            self.record_events(&address, events);
        }

        if unaddressed > 0 {
            self.unaddressed_drops = self
                .unaddressed_drops
                .saturating_add(u64::from(unaddressed));
            // Powers of two: one poll's worth says little, a climbing total
            // while the state stays `Synchronizing` says everything.
            if self.unaddressed_drops.is_power_of_two() {
                tracing::debug!(
                    dropped = self.unaddressed_drops,
                    state = ?self.state,
                    "packets arrived for an address in no peer of this match"
                );
            }
        }

        for (address, message) in &replies {
            self.transport.send_to(message, address);
        }

        let mut outgoing: Vec<(T::Address, Message<T::Input>)> = Vec::new();
        // Events are collected rather than recorded inline: `record_events`
        // takes `&mut self`, which cannot coexist with the `&mut self.peers`
        // this loop holds.
        let mut peer_events: Vec<(T::Address, Vec<PeerEvent>)> = Vec::new();
        for peer in &mut self.peers {
            let (messages, events) = peer.tick(current);
            let address = peer.address.clone();
            outgoing.extend(
                messages
                    .into_iter()
                    .map(|message| (address.clone(), message)),
            );
            peer_events.push((address, events));
        }
        for (address, events) in peer_events {
            self.record_events(&address, events);
        }
        // A skip is a debt of frames: a recommendation is taken when none is owed, and then it is paid
        // frame by frame, not set again at the next poll.
        if self.skip_frames == 0 {
            for peer in &mut self.peers {
                self.skip_frames = self.skip_frames.max(peer.take_skip());
            }
        }
        for (address, message) in &outgoing {
            self.transport.send_to(message, address);
        }

        self.refresh_state();
        self.refresh_confirmed_frame();
    }

    fn record_events(&mut self, address: &T::Address, events: Vec<PeerEvent>) {
        for event in events {
            self.events.push(match event {
                PeerEvent::Synchronized => Event::Synchronized {
                    address: address.clone(),
                },
                PeerEvent::Disconnected => Event::Disconnected {
                    address: address.clone(),
                },
                PeerEvent::Desync {
                    frame,
                    local,
                    remote,
                } => Event::Desync {
                    frame,
                    local,
                    remote,
                },
            });
        }
    }

    /// Promote to `Running` once every peer has handshaken.
    fn refresh_state(&mut self) {
        if self.state == SessionState::Running {
            return;
        }
        let all_ready = self
            .peers
            .iter()
            .all(|peer| peer.state() == PeerState::Running);
        if all_ready {
            tracing::debug!(peers = self.peers.len(), "every peer synchronized, running");
            self.state = SessionState::Running;
            self.events.push(Event::Running);
        }
    }

    /// The highest frame every player has a real input for.
    fn refresh_confirmed_frame(&mut self) {
        let live = self
            .peers
            .iter()
            .filter(|peer| peer.state() != PeerState::Disconnected);
        match confirmation(live.map(PeerProtocol::received_through)) {
            Confirmation::Everyone => self.sync.confirm_through(self.sync.current_frame()),
            Confirmation::Through(frame) => self.sync.confirm_through(frame),
            Confirmation::Nothing => {}
        }
    }

    /// Supply this peer's input for the current frame.
    ///
    /// Safe to call repeatedly for the same frame, which is what makes retrying
    /// after a declined `advance_frame` straightforward. The value that `advance_frame` filed
    /// for the frame is the one that stands: a later call replaces the input only until the
    /// frame has been tried once, and then it is the input of the next frame.
    ///
    /// # Errors
    /// Never currently; the signature returns `Result` so that a future
    /// version can reject input while not `Running` without a breaking
    /// change.
    pub fn add_local_input(&mut self, input: T::Input) -> Result<(), RollbackError> {
        self.local_input = Some(input);
        Ok(())
    }

    /// Advance one frame, rolling back first if a prediction turned out
    /// wrong. Fulfil the returned requests in order.
    ///
    /// One call advances at most one frame, however far behind the session is: a catch-up is one
    /// frame for each call, so call it once for each poll of the remote peers. The confirmed frame is
    /// raised once for each poll, so a caller that runs several `advance_frame` for one poll to catch up,
    /// with every input in, is held to `max_prediction + 1` frames for that poll.
    ///
    /// The local input is filed and sent the first time a frame is tried, before the prediction
    /// check: with a window of zero every peer waits for the others' input to a frame, and one that
    /// sent only after the check would be waited for in turn. A retry of the same frame keeps the input
    /// that was filed.
    ///
    /// # Errors
    /// [`RollbackError::PredictionLimit`] if the session is too far ahead of
    /// confirmation, or is deliberately yielding so a peer can catch up. Not
    /// a failure: render the same frame again and retry next tick.
    pub fn advance_frame(
        &mut self,
    ) -> Result<impl Iterator<Item = Request<T>> + use<T, Link>, RollbackError> {
        if self.state != SessionState::Running {
            return Err(RollbackError::PredictionLimit);
        }
        if self.skip_frames > 0 {
            self.skip_frames -= 1;
            return Err(RollbackError::PredictionLimit);
        }

        let Some(input) = self.local_input else {
            return Err(RollbackError::MissingLocalInput);
        };
        // File and send the input before the prediction gate, once a frame: the gate limits the
        // simulation, and with a window of zero every peer waits for the others' input to this frame,
        // so a peer that sent only after the gate would be waited for in turn. A retry of a frame that
        // is gated again finds its input filed.
        let current = self.sync.current_frame();
        if self.filed_at != Some(current) {
            let frame = self.sync.file_local_input(self.local_handle, input)?;
            // `filed_at` is set even when the queue dropped the input (a frame it already holds, which
            // peers have had in an earlier packet): a drop is the same on a retry, so there is nothing
            // to file or send again.
            self.filed_at = Some(current);
            if frame != Frame::NULL {
                for peer in &mut self.peers {
                    peer.send_input(frame, input);
                }
            }
        }
        if !self.sync.may_simulate_current() {
            return Err(RollbackError::PredictionLimit);
        }
        self.local_input = None;

        let mut requests = Vec::new();
        // Undo any frame a late input has invalidated before adding more.
        self.sync.check_simulation(&mut requests);
        requests.push(self.sync.save_current_state());
        requests.push(Request::AdvanceFrame {
            inputs: self.sync.synchronize_inputs(),
        });
        self.sync.advance_frame();
        Ok(requests.into_iter())
    }

    /// Publish the checksum of a confirmed frame so peers can compare.
    ///
    /// Call after fulfilling requests, with the last confirmed frame. Purely
    /// optional, and purely diagnostic — but it is the *only* thing that
    /// turns a silent divergence into a reported one.
    pub fn publish_checksum(&mut self) {
        let confirmed = self.sync.last_confirmed_frame();
        let due = checksums_due(
            confirmed,
            self.last_checksum_frame,
            CHECKSUM_EVERY,
            QUEUE_LEN,
        );
        for frame in due {
            // A frame whose state left the ring cannot be published, and is not waited for.
            self.last_checksum_frame = frame;
            let Some(cell) = self.sync.saved_state(frame) else {
                continue;
            };
            let Some(checksum) = cell.checksum() else {
                continue;
            };
            for peer in &mut self.peers {
                let message = peer.checksum_message(frame, checksum);
                self.transport.send_to(&message, &peer.address);
            }
        }
    }
}

/// A checksum is published for the frames that are a multiple of this, so two peers whose confirmed frames
/// are never the same still name the same frames: 10, 12 and 14 on one side, 11, 13 and 15 on the other,
/// share 8 and 12.
const CHECKSUM_EVERY: i32 = 4;

/// The frames to publish a checksum for, oldest first, when the last frame confirmed is `confirmed` and the last one
/// handled is `published`: every multiple of `every` past `published` and at or below `confirmed` that can still be in the ring. A caller that
/// confirms several frames at once, eight on one end and seven on the other, still names the frames of the other end, which a single
/// highest multiple would not: A at 8, 16, 24 and B at 7, 15, 23 share none.
fn checksums_due(confirmed: Frame, published: Frame, every: i32, ring: usize) -> Vec<Frame> {
    let mut due = Vec::new();
    if confirmed == Frame::NULL || every <= 0 {
        return due;
    }
    let ring: i32 = i32::try_from(ring).unwrap_or(i32::MAX);
    let oldest_in_ring = confirmed.get().saturating_sub(ring);
    let after: i32 = published.get().max(oldest_in_ring);
    // `None` past the last multiple that an `i32` holds.
    let mut next = if after < 0 {
        Some(0)
    } else {
        (after / every)
            .checked_add(1)
            .and_then(|count| count.checked_mul(every))
    };
    while let Some(frame) = next.filter(|frame| *frame <= confirmed.get()) {
        due.push(Frame::new(frame));
        next = frame.checked_add(every);
    }
    due
}

/// What the live peers' input confirms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Confirmation {
    /// No peer is live: everything simulated is confirmed. A peer that is gone yields no input, so the frames
    /// simulated for it stand as they were guessed: no real input will ever contradict them, and nothing is left
    /// to roll back to before the current frame.
    Everyone,
    /// Every live peer has input through this frame.
    Through(Frame),
    /// A live peer has sent no input yet, so no frame is confirmed.
    Nothing,
}

/// What the live peers confirm, given the frame that each has input through (`None` before its first
/// input): the lowest of them when all have one.
fn confirmation(received: impl Iterator<Item = Option<Frame>>) -> Confirmation {
    let mut lowest: Option<Frame> = None;
    for through in received {
        let Some(frame) = through else {
            return Confirmation::Nothing;
        };
        lowest = Some(lowest.map_or(frame, |held| held.min(frame)));
    }
    lowest.map_or(Confirmation::Everyone, Confirmation::Through)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{P2PSession, QUEUE_LEN, checksums_due};
    use crate::frame::Frame;
    use crate::player_handle::PlayerHandle;
    use crate::rollback_error::RollbackError;
    use crate::test_game::{TestGame, TestInput};
    use crate::transport::{Message, Transport};

    /// A transport that sends nothing and hears nothing.
    struct Mute;

    impl Transport<TestGame> for Mute {
        fn send_to(&mut self, _message: &Message<TestInput>, _address: &String) {}

        fn receive_all(&mut self) -> Vec<(String, Message<TestInput>)> {
            Vec::new()
        }
    }

    fn session(
        max_prediction: usize,
        input_delay: usize,
    ) -> Result<P2PSession<TestGame, Mute>, RollbackError> {
        let players = vec!["a".to_owned(), "b".to_owned()];
        P2PSession::new(
            players,
            PlayerHandle::new(0),
            Mute,
            max_prediction,
            input_delay,
            1,
        )
    }

    #[test]
    fn a_delay_and_a_window_the_input_ring_cannot_hold_are_refused() {
        let _guard = ::habilis_network_test_tracing::init();

        assert!(session(8, 2).is_ok(), "an ordinary window is built");
        assert!(
            session(8, 1_000).is_err(),
            "a delay past the ring would drop every input the session files"
        );
        assert!(
            session(1_000, 0).is_err(),
            "a window past the ring would roll back to frames that are gone"
        );
    }

    /// Two ends that confirm eight frames at a call, one of them a frame behind the other, still name frames in common: each frame that a call
    /// passes is published, not only the highest multiple.
    #[test]
    fn two_ends_that_confirm_several_frames_at_a_call_publish_frames_in_common() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut published_left = Vec::new();
        let mut published_right = Vec::new();
        let mut left = Frame::NULL;
        let mut right = Frame::NULL;

        for confirmed in [8, 16, 24] {
            for due in checksums_due(Frame::new(confirmed), left, 4, QUEUE_LEN) {
                left = due;
                published_left.push(due.get());
            }
        }
        for confirmed in [7, 15, 23] {
            for due in checksums_due(Frame::new(confirmed), right, 4, QUEUE_LEN) {
                right = due;
                published_right.push(due.get());
            }
        }

        assert_eq!(
            published_left,
            [0, 4, 8, 12, 16, 20, 24],
            "one end names every multiple it passed"
        );
        assert_eq!(
            published_right,
            [0, 4, 8, 12, 16, 20],
            "the other end names the ones it passed"
        );
        assert!(
            published_left
                .iter()
                .any(|frame| published_right.contains(frame)),
            "the two share frames"
        );
        assert!(
            checksums_due(Frame::NULL, Frame::NULL, 4, QUEUE_LEN).is_empty(),
            "nothing confirmed, nothing due"
        );
    }

    /// The multiple after the last one that an `i32` holds does not exist, so nothing more is due.
    #[test]
    fn the_checksums_due_at_the_last_frames_do_not_overflow() {
        let _guard = ::habilis_network_test_tracing::init();
        let last_multiple = i32::MAX - 3;

        assert_eq!(
            checksums_due(Frame::MAX, Frame::new(last_multiple - 1), 4, QUEUE_LEN),
            [Frame::new(last_multiple)],
            "the last multiple is due, and the step past it ends the list"
        );
        assert!(
            checksums_due(Frame::MAX, Frame::new(last_multiple), 4, QUEUE_LEN).is_empty(),
            "no multiple is left past the last one"
        );
        assert!(
            checksums_due(Frame::MAX, Frame::MAX, 1, QUEUE_LEN).is_empty(),
            "no frame is left past the last one"
        );
    }
}
