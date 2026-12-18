//! One remote peer: handshake, input exchange, liveness.
//!
//! A session owns one of these per remote player. It is a pure state
//! machine — it never touches the transport itself, it produces outgoing
//! [`Message`]s for the session to send and consumes incoming ones. That
//! keeps it testable without a socket and keeps all the I/O in one place.
//!
//! Lifecycle: [`PeerState::Syncing`] until a handshake completes in both
//! directions, then [`PeerState::Running`] for the match, then
//! [`PeerState::Disconnected`] if the peer goes quiet past the timeout.

use crate::config::Config;
use crate::frame::Frame;
use crate::input_queue::QUEUE_LEN;
use crate::player_handle::PlayerHandle;
use crate::time_sync::{TimeSync, frame_advantage};
use crate::transport::{Body, InputPacket, Message};

use std::iter::Enumerate;
use std::{fmt, mem, slice};
/// Handshake round-trips before a peer is considered reachable. More than
/// one because a single reply only proves the path worked once.
const SYNC_ROUNDTRIPS: u32 = 5;

/// Ticks between resends of an unanswered sync request.
///
/// A request on every tick until it is answered is a feedback loop: the
/// peer echoes each one, only the reply matching the current token advances
/// the handshake, and the rest are discarded. When the loop ticks faster than the transport drains — a slow machine, a busy
/// runner — the queue grows faster than the useful reply can reach the front,
/// and the handshake stops converging at all. Measured on a two-peer
/// loopback match: 4 discarded replies per peer on a developer laptop, 256 on
/// a shared CI runner, and two runs that never finished inside 60s.
///
/// Eight ticks bounds the outstanding requests without slowing the handshake
/// noticeably: a round trip that completes is answered immediately, because
/// [`PeerProtocol::on_message`] clears the counter when the token rotates.
const SYNC_RESEND_EVERY_TICKS: u32 = 8;

/// Ticks without hearing anything before a peer is declared gone.
///
/// Generous on purpose: a browser tab that is backgrounded has its
/// `requestAnimationFrame` suspended entirely, so a peer can legitimately go
/// silent for a long time and come back. Dropping them eagerly would end
/// matches that were merely paused.
const DISCONNECT_TIMEOUT_TICKS: u32 = 600;

/// Ticks between quality reports.
const QUALITY_REPORT_INTERVAL: u32 = 60;

/// Where a peer is in its lifecycle.
///
/// # Examples
///
/// A peer that is handshaking has not gone silent.
///
/// ```
/// use habilis_network_netplay::PeerState;
///
/// assert_ne!(PeerState::Syncing, PeerState::Disconnected);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PeerState {
    /// Handshaking. No inputs are exchanged yet.
    Syncing,
    /// Handshake done; exchanging inputs.
    Running,
    /// Silent past the timeout.
    Disconnected,
}

/// Something worth telling the application about.
#[derive(Debug, Clone, PartialEq, Eq, Copy)]
pub(crate) enum PeerEvent {
    /// The handshake completed and this peer is now exchanging inputs.
    Synchronized,
    /// The peer went silent past the timeout.
    Disconnected,
    /// The peer's checksum for a frame disagrees with ours.
    Desync {
        /// The frame that disagreed.
        frame: Frame,
        /// Our checksum.
        local: u128,
        /// Theirs.
        remote: u128,
    },
}

/// One remote peer's connection.
#[derive(Clone)]
pub(crate) struct PeerProtocol<T: Config> {
    pub(crate) address: T::Address,
    /// Which player handle this peer drives.
    pub(crate) handle: PlayerHandle,
    state: PeerState,
    /// Our session nonce, stamped on everything we send.
    magic: u32,
    /// Theirs, learned from the first reply to one of our own sync requests;
    /// anything else is stale.
    remote_magic: Option<u32>,
    /// Handshake round-trips still owed.
    roundtrips_left: u32,
    /// Token echoed in the current outstanding sync request.
    sync_token: u32,
    /// Ticks since the outstanding sync request went out, so it is resent on
    /// a cadence rather than every tick. `0` means "send one now".
    since_sync_request: u32,
    /// Highest frame we have a real input from this peer for.
    last_received_frame: Frame,
    /// Highest frame *they* have acked from us — everything past this is
    /// resent for redundancy.
    last_acked_frame: Frame,
    /// Our own inputs not yet known to have arrived, oldest first.
    pending: Vec<(Frame, T::Input)>,
    /// Ticks since we last heard anything.
    silent_ticks: u32,
    /// Ticks since the last quality report went out.
    since_quality_report: u32,
    /// Their self-reported frame advantage.
    remote_advantage: i32,
    time_sync: TimeSync,
    /// Checksums we have advertised, so a mismatch can be attributed.
    local_checksums: Vec<(Frame, u128)>,
    /// Checksums of the peer for frames that we had not published yet, kept until we do.
    remote_checksums: Vec<(Frame, u128)>,
    /// Desyncs found when our own checksum came after the peer's, until the next tick reports them.
    deferred: Vec<PeerEvent>,
    /// Packets discarded for carrying a foreign session nonce, sync replies
    /// discarded for echoing a spent token, and other packets discarded
    /// before the peer's nonce is latched. All are silent drops that leave a
    /// session stuck in `Synchronizing` with traffic flowing both ways, which
    /// is indistinguishable from a dead peer without a count. Diagnostic
    /// only — nothing reads them but the log.
    foreign_magic_drops: u32,
    stale_token_drops: u32,
    unlatched_drops: u32,
}

impl<T: Config> fmt::Debug for PeerProtocol<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("PeerProtocol");
        debug
            .field("addr", &self.address)
            .field("handle", &self.handle)
            .field("state", &self.state);
        debug
            .field("last_received_frame", &self.last_received_frame)
            .field("last_acked_frame", &self.last_acked_frame)
            .finish_non_exhaustive()
    }
}

impl<T: Config> PeerProtocol<T> {
    pub(crate) fn new(address: T::Address, handle: PlayerHandle, magic: u32) -> Self {
        Self {
            address,
            handle,
            state: PeerState::Syncing,
            magic,
            remote_magic: None,
            roundtrips_left: SYNC_ROUNDTRIPS,
            // Derived from our own nonce so the first request is answerable
            // without any shared randomness.
            sync_token: magic ^ 0x5bf0_3635,
            since_sync_request: 0,
            last_received_frame: Frame::NULL,
            last_acked_frame: Frame::NULL,
            pending: Vec::new(),
            silent_ticks: 0,
            since_quality_report: 0,
            remote_advantage: 0,
            time_sync: TimeSync::default(),
            local_checksums: Vec::new(),
            remote_checksums: Vec::new(),
            deferred: Vec::new(),
            foreign_magic_drops: 0,
            stale_token_drops: 0,
            unlatched_drops: 0,
        }
    }

    pub(crate) fn state(&self) -> PeerState {
        self.state
    }

    /// The last frame received, or `None` before the first input arrived.
    pub(crate) fn received_through(&self) -> Option<Frame> {
        (self.last_received_frame != Frame::NULL).then_some(self.last_received_frame)
    }

    /// The skip to take, once: see [`TimeSync::take_skip`].
    pub(crate) fn take_skip(&mut self) -> u32 {
        if self.state == PeerState::Running {
            self.time_sync.take_skip()
        } else {
            0
        }
    }

    /// Queue one of our own inputs for delivery.
    pub(crate) fn send_input(&mut self, frame: Frame, input: T::Input) {
        // A peer that is gone sends nothing, so nothing queued for it would ever be drained.
        if self.state == PeerState::Disconnected {
            return;
        }
        self.pending.push((frame, input));
    }

    /// Record a confirmed-state checksum and build the packet advertising
    /// it, so the peer can compare against its own.
    ///
    /// Records as well as sends: the comparison happens on whichever side
    /// receives the *other's* value, so both need their own on file.
    pub(crate) fn checksum_message(&mut self, frame: Frame, checksum: u128) -> Message<T::Input> {
        self.local_checksums.push((frame, checksum));
        // Only recent frames can still be contested.
        if self.local_checksums.len() > CHECKSUMS_KEPT {
            self.local_checksums.remove(0);
        }
        // The peer's checksum can have come first: compare now.
        let theirs = self
            .remote_checksums
            .iter()
            .find(|(seen, _)| *seen == frame)
            .map(|(_, value)| *value);
        if let Some(remote) = theirs {
            self.remote_checksums.retain(|(seen, _)| *seen != frame);
            if compare(Some(checksum), remote) == Compare::Desync {
                self.deferred.push(PeerEvent::Desync {
                    frame,
                    local: checksum,
                    remote,
                });
            }
        }
        self.wrap(Body::Checksum { frame, checksum })
    }

    /// Everything to send this tick, and any events for the application.
    pub(crate) fn tick(
        &mut self,
        current_frame: Frame,
    ) -> (Vec<Message<T::Input>>, Vec<PeerEvent>) {
        let mut out = Vec::new();
        let mut events = mem::take(&mut self.deferred);

        self.silent_ticks = self.silent_ticks.saturating_add(1);
        if self.state != PeerState::Disconnected && self.silent_ticks > DISCONNECT_TIMEOUT_TICKS {
            tracing::debug!(
                handle = self.handle.index(),
                silent_ticks = self.silent_ticks,
                was = ?self.state,
                "peer went silent past the disconnect timeout"
            );
            self.state = PeerState::Disconnected;
            events.push(PeerEvent::Disconnected);
            return (out, events);
        }

        match self.state {
            PeerState::Syncing => {
                // Only when one is due: see `SYNC_RESEND_EVERY_TICKS` for why
                // sending on every tick stops the handshake converging.
                if self.since_sync_request == 0 {
                    out.push(self.wrap(Body::SyncRequest {
                        token: self.sync_token,
                    }));
                }
                self.since_sync_request = (self.since_sync_request + 1) % SYNC_RESEND_EVERY_TICKS;
            }
            PeerState::Running => {
                out.extend(self.input_message());
                self.since_quality_report = self.since_quality_report.saturating_add(1);
                if self.since_quality_report >= QUALITY_REPORT_INTERVAL {
                    self.since_quality_report = 0;
                    let advantage = frame_advantage(current_frame, self.last_received_frame)
                        .clamp(i32::from(i8::MIN), i32::from(i8::MAX));
                    out.push(self.wrap(Body::QualityReport {
                        // Clamped to i8's range immediately above, so this
                        // conversion cannot fail.
                        frame_advantage: i8::try_from(advantage).unwrap_or(0),
                        ping: u64::from(self.silent_ticks),
                    }));
                }
                self.time_sync.advance(
                    frame_advantage(current_frame, self.last_received_frame),
                    self.remote_advantage,
                );
            }
            PeerState::Disconnected => {}
        }
        (out, events)
    }

    /// The input packet for this tick, if there is anything unacked.
    fn input_message(&mut self) -> Option<Message<T::Input>> {
        // Drop what the peer has confirmed; resend everything else.
        self.pending
            .retain(|(frame, _)| *frame > self.last_acked_frame);
        let start_frame = self.pending.first().map(|(frame, _)| *frame)?;
        // The oldest unacked inputs that fit one packet: a packet past the wire limit is dropped by the
        // layer below and never arrives, and since the peer then never acks, the same packet would be
        // built again for the rest of the match. What does not fit goes in the next one, once these are acked.
        let mut count = self.pending.len();
        // A short run of small inputs is sent whole and not measured: the measure is a serialization of the whole message, and a peer that is up
        // to date has a run of a few inputs on every tick. "Small" is read off each input of the run, which costs a few bytes of
        // serialization each and not a message: the run fits when the sum of their sizes, and the envelope, fit the budget. Inputs of a larger
        // type take the measured path below.
        if count <= UNMEASURED_RUN && self.run_fits_unmeasured(count) {
            return Some(self.input_packet(start_frame, count));
        }
        loop {
            let message = self.input_packet(start_frame, count);
            let size = serde_json::to_string(&message).map_or(0, |text| text.len());
            if size <= INPUT_PACKET_BUDGET || count <= 1 {
                return Some(message);
            }
            count = (count * INPUT_PACKET_BUDGET / size).clamp(1, count - 1);
        }
    }

    /// Whether the oldest `count` unacked inputs fit [`INPUT_PACKET_BUDGET`] without the message being measured: the sum of the sizes of their encodings, a comma
    /// for each, and the room that [`ENVELOPE_ALLOWANCE`] keeps for the rest of the message. Each input is encoded on its own (at most
    /// [`UNMEASURED_RUN`] of them, a few bytes each), because the size of an input can vary with its value: a small one first does not say that a later one is small.
    fn run_fits_unmeasured(&self, count: usize) -> bool {
        let mut total = ENVELOPE_ALLOWANCE;
        let run = self.pending.iter().take(count);
        for (_, input) in run {
            let Ok(text) = serde_json::to_string(input) else {
                return false;
            };
            total = total.saturating_add(text.len()).saturating_add(1);
        }
        total <= INPUT_PACKET_BUDGET
    }

    /// The input packet of the oldest `count` unacked inputs, which start at `start_frame`.
    fn input_packet(&self, start_frame: Frame, count: usize) -> Message<T::Input> {
        let inputs: Vec<T::Input> = self
            .pending
            .iter()
            .take(count)
            .map(|(_, input)| *input)
            .collect();
        self.wrap(Body::Input(InputPacket {
            start_frame,
            ack_frame: self.ack_frame(),
            inputs,
        }))
    }

    /// The highest frame received contiguously, or `None` before the first.
    fn ack_frame(&self) -> Option<Frame> {
        (self.last_received_frame != Frame::NULL).then_some(self.last_received_frame)
    }

    fn wrap(&self, body: Body<T::Input>) -> Message<T::Input> {
        Message {
            magic: self.magic,
            body,
        }
    }

    /// Count a sync reply that echoes a spent token. Every request is resent
    /// until it is answered, so a few are normal. A count that keeps
    /// climbing while `roundtrips_left` does not is the handshake failing to
    /// converge.
    fn note_stale_reply(&mut self, token: u32) {
        self.stale_token_drops = self.stale_token_drops.saturating_add(1);
        if self.stale_token_drops.is_power_of_two() {
            tracing::debug!(
                handle = self.handle.index(),
                expected = self.sync_token,
                received = token,
                roundtrips_left = self.roundtrips_left,
                drops = self.stale_token_drops,
                "dropped a sync reply echoing a spent token"
            );
        }
    }

    /// Whether `message` belongs to the peer's current session. The peer's
    /// nonce is latched only on a reply to this session's own request: the
    /// first packet to arrive can be a leftover from the peer's previous
    /// match, and latching that would drop every packet of its current
    /// session as foreign. Until then, requests are still answered while this
    /// session is syncing, so the peer's handshake is not held up by ours.
    ///
    /// Nothing before the latch resets the silence timer, not even an
    /// answered request. A peer whose replies never reach us is therefore
    /// declared disconnected after [`DISCONNECT_TIMEOUT_TICKS`], instead of
    /// staying alive in a handshake that cannot finish.
    fn admit(&mut self, message: &Message<T::Input>, replies: &mut Vec<Message<T::Input>>) -> bool {
        let (kind, token_matches) = match &message.body {
            Body::SyncRequest { .. } => (BodyKind::Request, false),
            Body::SyncReply { token } => (BodyKind::Reply, *token == self.sync_token),
            Body::Input(_)
            | Body::InputAck { .. }
            | Body::QualityReport { .. }
            | Body::QualityReply { .. }
            | Body::KeepAlive
            | Body::Checksum { .. } => (BodyKind::Other, false),
        };
        match admission(
            self.state,
            self.remote_magic,
            message.magic,
            kind,
            token_matches,
        ) {
            Admission::Take => true,
            Admission::Latch => {
                tracing::debug!(
                    handle = self.handle.index(),
                    remote_magic = message.magic,
                    "latched the peer's session nonce"
                );
                self.remote_magic = Some(message.magic);
                true
            }
            Admission::Answer => {
                if let Body::SyncRequest { token } = &message.body {
                    replies.push(self.wrap(Body::SyncReply { token: *token }));
                }
                false
            }
            Admission::Drop(Why::Gone) => false,
            Admission::Drop(Why::ForeignMagic) => {
                self.foreign_magic_drops = self.foreign_magic_drops.saturating_add(1);
                // Powers of two: the drop that matters is the first one, and a
                // wedged handshake produces thousands a second.
                if self.foreign_magic_drops.is_power_of_two() {
                    tracing::debug!(
                        handle = self.handle.index(),
                        expected = self.remote_magic,
                        received = message.magic,
                        drops = self.foreign_magic_drops,
                        "dropped a packet from a foreign session"
                    );
                }
                false
            }
            Admission::Drop(Why::StaleReply) => {
                if let Body::SyncReply { token } = &message.body {
                    self.note_stale_reply(*token);
                }
                false
            }
            Admission::Drop(Why::Unlatched) => {
                self.unlatched_drops = self.unlatched_drops.saturating_add(1);
                if self.unlatched_drops.is_power_of_two() {
                    tracing::debug!(
                        handle = self.handle.index(),
                        received = message.magic,
                        drops = self.unlatched_drops,
                        "dropped a packet before the peer answered this session's handshake"
                    );
                }
                false
            }
        }
    }

    /// Handle a packet from this peer.
    ///
    /// Returns any inputs to feed the rollback engine, as
    /// `(frame, input)` pairs, plus events for the application. Stale
    /// packets — wrong nonce — are dropped silently.
    pub(crate) fn on_message(
        &mut self,
        message: &Message<T::Input>,
        replies: &mut Vec<Message<T::Input>>,
    ) -> (Vec<(Frame, T::Input)>, Vec<PeerEvent>) {
        let mut inputs = Vec::new();
        let mut events = Vec::new();

        if !self.admit(message, replies) {
            return (inputs, events);
        }
        self.silent_ticks = 0;

        match &message.body {
            Body::SyncRequest { token } => {
                replies.push(self.wrap(Body::SyncReply { token: *token }));
            }
            Body::SyncReply { token } => {
                if self.state == PeerState::Syncing && *token == self.sync_token {
                    self.roundtrips_left = self.roundtrips_left.saturating_sub(1);
                    // Fresh token each round so a duplicated reply cannot
                    // advance the handshake twice.
                    self.sync_token = self.sync_token.wrapping_mul(1_664_525).wrapping_add(1);
                    // The next round's request is due now, not in a cadence's
                    // time: this reply is the proof the last one arrived.
                    self.since_sync_request = 0;
                    tracing::debug!(
                        handle = self.handle.index(),
                        roundtrips_left = self.roundtrips_left,
                        "sync round trip"
                    );
                    if self.roundtrips_left == 0 {
                        self.state = PeerState::Running;
                        events.push(PeerEvent::Synchronized);
                    }
                } else if self.state == PeerState::Syncing {
                    self.note_stale_reply(*token);
                }
            }
            Body::Input(packet) => {
                if let Some(ack_frame) = packet.ack_frame {
                    self.last_acked_frame = self.last_acked_frame.max(ack_frame);
                }
                // A run that starts past the next frame we need would leave a
                // hole, and the rollback engine requires contiguity. Drop it
                // and wait — the sender resends everything unacked, so the
                // missing frames are already on their way.
                //
                // The *first* packet is exempt. A sender with input delay
                // files its first real input at frame `delay`, having filled
                // the frames below it with the default input, so its first
                // packet legitimately starts above zero. That is not a hole:
                // our own queue fills the same frames the same way through
                // the same code path, so both sides agree on them.
                match take_up(self.last_received_frame, packet) {
                    Err(Dropped::Hole) => {
                        tracing::trace!(
                            handle = self.handle.index(),
                            start_frame = packet.start_frame.get(),
                            last_received_frame = self.last_received_frame.get(),
                            "dropped an input packet that would leave a hole"
                        );
                        return (inputs, events);
                    }
                    Err(Dropped::PastRing) => {
                        tracing::trace!(
                            handle = self.handle.index(),
                            start_frame = packet.start_frame.get(),
                            "dropped a first input packet that starts more than a ring past frame 0"
                        );
                        return (inputs, events);
                    }
                    Err(Dropped::PastLastFrame) => {
                        tracing::trace!(
                            handle = self.handle.index(),
                            start_frame = packet.start_frame.get(),
                            inputs = packet.inputs.len(),
                            "dropped an input packet that runs past the last frame"
                        );
                        return (inputs, events);
                    }
                    Ok(taken) => inputs = taken,
                }
                if let Some((frame, _)) = inputs.last() {
                    self.last_received_frame = *frame;
                }
                replies.push(self.wrap(Body::InputAck {
                    ack_frame: self.ack_frame(),
                }));
            }
            Body::InputAck { ack_frame } => {
                if let Some(ack_frame) = ack_frame {
                    self.last_acked_frame = self.last_acked_frame.max(*ack_frame);
                }
            }
            Body::QualityReport {
                frame_advantage,
                ping,
            } => {
                self.remote_advantage = i32::from(*frame_advantage);
                replies.push(self.wrap(Body::QualityReply { pong: *ping }));
            }
            Body::QualityReply { .. } | Body::KeepAlive => {}
            Body::Checksum { frame, checksum } => {
                let ours = self
                    .local_checksums
                    .iter()
                    .find(|(seen, _)| seen == frame)
                    .map(|(_, value)| *value);
                match compare(ours, *checksum) {
                    Compare::Match => {}
                    Compare::Desync => events.push(PeerEvent::Desync {
                        frame: *frame,
                        local: ours.unwrap_or_default(),
                        remote: *checksum,
                    }),
                    Compare::NotYet => {
                        self.remote_checksums.retain(|(seen, _)| seen != frame);
                        self.remote_checksums.push((*frame, *checksum));
                        if self.remote_checksums.len() > CHECKSUMS_KEPT {
                            self.remote_checksums.remove(0);
                        }
                    }
                }
            }
        }
        (inputs, events)
    }
}

/// Why an input packet is not taken up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dropped {
    /// It starts past the next frame that is needed.
    Hole,
    /// Its run of inputs goes past the last frame number.
    PastLastFrame,
    /// A first packet that starts more than a ring of frames past frame 0: the input queue drops it, so it must not count as received.
    /// The input delay is the sender's own and this end does not know it, so the ring is the bound.
    PastRing,
}

/// The most bytes of JSON that one input packet may take: the whole message that carries it must stay under
/// the wire limit of one gossip message (3840 bytes), with its envelope, and a sealed body grows by a third.
const INPUT_PACKET_BUDGET: usize = 2048;

/// A run of this many unacked inputs or fewer is sent without being measured against [`INPUT_PACKET_BUDGET`], when its inputs are small.
const UNMEASURED_RUN: usize = 8;

/// The bytes of an input packet that are not its inputs: the magic, the body tag, the start frame and the ack, with room to spare.
const ENVELOPE_ALLOWANCE: usize = 256;

/// How many checksums of each side are kept for a comparison: only recent frames can still be contested.
const CHECKSUMS_KEPT: usize = 64;

/// The outcome of comparing the two checksums of one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Compare {
    /// Both ends computed the same state.
    Match,
    /// They computed different states.
    Desync,
    /// Ours is not published yet: the peer's is kept, and compared when it is.
    NotYet,
}

/// Compare our checksum of a frame, if we have published it, with the peer's.
fn compare(ours: Option<u128>, theirs: u128) -> Compare {
    match ours {
        Some(value) if value == theirs => Compare::Match,
        Some(_) => Compare::Desync,
        None => Compare::NotYet,
    }
}

/// What a packet is, as far as admitting it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyKind {
    /// A request of the handshake.
    Request,
    /// A reply of the handshake.
    Reply,
    /// Anything else.
    Other,
}

/// Why a packet is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Why {
    /// The peer is disconnected: it is gone for this session, whatever its magic says.
    Gone,
    /// The packet is of another session than the one latched.
    ForeignMagic,
    /// A reply to a request other than the outstanding one.
    StaleReply,
    /// A packet other than a handshake before the peer answered this session's handshake.
    Unlatched,
}

/// What a peer does with a packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admission {
    /// The packet is of the peer's session: it is acted on, and it resets the silence.
    Take,
    /// The packet is the reply that this session asked for: the peer's nonce is latched, and the packet is taken.
    Latch,
    /// A request, answered while the handshake runs. It is no sign of life, so the silence is not reset.
    Answer,
    /// The packet is dropped, and the silence is not reset.
    Drop(Why),
}

/// Which packets of which peer reach the session. A disconnected peer takes nothing, since a late input of it would
/// land behind the window that the other peers ran on. Until the peer's nonce is latched only the reply to this
/// session's own request counts, because the first packet to arrive can be a leftover from the peer's previous
/// match; once it is latched, a packet of another nonce is foreign.
fn admission(
    state: PeerState,
    remote_magic: Option<u32>,
    magic: u32,
    kind: BodyKind,
    token_matches: bool,
) -> Admission {
    if state == PeerState::Disconnected {
        return Admission::Drop(Why::Gone);
    }
    match (remote_magic, kind) {
        (Some(known), _) if known != magic => Admission::Drop(Why::ForeignMagic),
        (Some(_), _) => Admission::Take,
        (None, BodyKind::Reply) if state == PeerState::Syncing && token_matches => Admission::Latch,
        (None, BodyKind::Request) if state == PeerState::Syncing => Admission::Answer,
        (None, BodyKind::Reply) => Admission::Drop(Why::StaleReply),
        (None, BodyKind::Request | BodyKind::Other) => Admission::Drop(Why::Unlatched),
    }
}

/// The `(frame, input)` pairs of `packet` that are not received yet, when the last frame received
/// is `last_received`, or why the packet is not taken up.
///
/// A run that starts past the next frame we need would leave a hole, and the rollback engine
/// requires contiguity. It is dropped and we wait: the sender resends everything unacked, so the
/// missing frames are already on their way. The *first* packet is exempt. A sender with input delay
/// files its first real input at frame `delay`, having filled the frames below it with the default
/// input, so its first packet legitimately starts above zero. That is not a hole: our own queue fills
/// the same frames the same way through the same code path, so both sides agree on them.
///
/// A peer chooses the frame of its packet, so a run that would pass the last frame number is dropped
/// too: its frames would repeat, and the engine takes them in order.
fn take_up<Input: Copy>(
    last_received: Frame,
    packet: &InputPacket<Input>,
) -> Result<Vec<(Frame, Input)>, Dropped> {
    if last_received != Frame::NULL && packet.start_frame > last_received + 1 {
        return Err(Dropped::Hole);
    }
    if last_received == Frame::NULL
        && i64::from(packet.start_frame.get()) > i64::try_from(QUEUE_LEN).unwrap_or(i64::MAX)
    {
        return Err(Dropped::PastRing);
    }
    let count = i64::try_from(packet.inputs.len()).unwrap_or(i64::MAX);
    let last = i64::from(packet.start_frame.get()).saturating_add(count) - 1;
    if last > i64::from(i32::MAX) {
        return Err(Dropped::PastLastFrame);
    }
    let mut taken = Vec::new();
    let indexed_inputs: Enumerate<slice::Iter<'_, Input>> = packet.inputs.iter().enumerate();
    for (offset, input) in indexed_inputs {
        let frame = packet.start_frame + i32::try_from(offset).unwrap_or(i32::MAX);
        // Only what we have not already filed — resends are the norm, not an anomaly.
        if frame > last_received {
            taken.push((frame, *input));
        }
    }
    Ok(taken)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod fuzz {
    use std::fs;
    use std::path::Path;

    use super::PeerProtocol;
    use crate::frame::Frame;
    use crate::player_handle::PlayerHandle;
    use crate::test_game::{TestGame, TestInput};
    use crate::transport::Message;

    /// What the packets of a peer must hold for any bytes: each line that parses as a message writes and reads back as itself, and a peer
    /// that takes the messages in order, whatever they say, never panics, never gives back a frame that it already passed (the frame that it has
    /// received through does not go back), and answers a tick. The lines are one sequence, so a state that only a sequence reaches is reached.
    fn check_peer_messages(bytes: &[u8]) {
        let mut peer: PeerProtocol<TestGame> =
            PeerProtocol::new("peer".to_owned(), PlayerHandle::new(1), 0xabcd_1234);
        let mut received = peer.received_through();
        let mut replies = Vec::new();
        for line in bytes.split(|byte| *byte == b'\n') {
            let read: Result<Message<TestInput>, serde_json::Error> = serde_json::from_slice(line);
            let Ok(message) = read else {
                continue;
            };
            let written =
                serde_json::to_string(&message).expect("a message that was read serializes");
            let again: Result<Message<TestInput>, serde_json::Error> =
                serde_json::from_str(&written);
            assert_eq!(
                again.ok(),
                Some(message.clone()),
                "a message reads back as itself"
            );

            let _ = peer.on_message(&message, &mut replies);
            let _ = peer.tick(Frame::NULL);
            let now = peer.received_through();
            assert!(
                now >= received,
                "the frame received through went back: {received:?} to {now:?}"
            );
            received = now;
            replies.clear();
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn peer_messages_hold_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_peer_messages(bytes));
    }

    /// The golden vectors are the seeds: each message fixture goes through the property alone, and all of them as one sequence.
    #[test]
    fn peer_messages_hold_for_the_golden_vectors() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors");
        let mut all: Vec<u8> = Vec::new();
        let mut seen = 0;
        for entry in fs::read_dir(dir).expect("the fixtures are there") {
            let path = entry.expect("an entry").path();
            let name: &str = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            if !name.starts_with("message-") {
                continue;
            }
            let text = fs::read(&path).expect("a fixture reads");
            check_peer_messages(&text);
            all.extend_from_slice(&text);
            seen += 1;
        }
        check_peer_messages(&all);
        assert!(seen >= 10, "the message fixtures were found: {seen}");
    }
}

#[cfg(test)]
mod tests {
    use super::{Body, PeerEvent, PeerProtocol, PeerState, QUEUE_LEN, SYNC_RESEND_EVERY_TICKS};
    use crate::config::Config;
    use crate::frame::Frame;
    use crate::player_handle::PlayerHandle;
    use crate::test_game::TestGame;
    use crate::transport::Message;

    use crate::{test_game, transport};
    /// A packet with a `-1` ack frame. The `-1` is not a frame, so a peer
    /// refuses the packet; it does not read it as [`Frame::NULL`] and play on.
    #[test]
    fn a_packet_with_the_minus_one_ack_frame_is_a_parse_error() {
        let _guard = ::habilis_network_test_tracing::init();
        let old = r#"{"magic":2882343476,"body":{"Input":{"start_frame":5,"ack_frame":-1,"inputs":[7]}}}"#;
        let parsed: Result<Message<test_game::TestInput>, serde_json::Error> =
            serde_json::from_str(old);
        let error = parsed.expect_err("a negative frame is refused");
        assert!(error.to_string().contains("negative"), "{error}");
    }

    fn syncing_peer() -> PeerProtocol<TestGame> {
        PeerProtocol::new("peer".to_owned(), PlayerHandle::new(1), 0xabcd_1234)
    }

    /// How many sync requests one tick produced.
    fn requests(peer: &mut PeerProtocol<TestGame>) -> usize {
        let (out, _) = peer.tick(Frame::NULL);
        out.iter()
            .filter(|message| matches!(message.body, Body::SyncRequest { .. }))
            .count()
    }

    /// A request on every tick is a feedback loop: the peer echoes each one,
    /// every reply but the newest is discarded, and on a machine that ticks
    /// faster than the transport drains the handshake stops converging. See
    /// [`SYNC_RESEND_EVERY_TICKS`].
    #[test]
    fn a_syncing_peer_resends_on_a_cadence_not_every_tick() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = syncing_peer();
        assert_eq!(requests(&mut peer), 1, "the first request goes out at once");
        for tick in 1..SYNC_RESEND_EVERY_TICKS {
            assert_eq!(
                requests(&mut peer),
                0,
                "tick {tick} resent while one was still outstanding"
            );
        }
        assert_eq!(requests(&mut peer), 1, "the unanswered request is resent");
    }

    /// The cadence is a ceiling on *unanswered* requests, not a floor on the
    /// handshake: an answered round trip is proof the path works, so the next
    /// request is due immediately rather than a cadence later.
    #[test]
    fn an_answered_round_trip_releases_the_next_request_at_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = syncing_peer();
        let (out, _) = peer.tick(Frame::NULL);
        let Some(Body::SyncRequest { token }) = out.first().map(|message| message.body.clone())
        else {
            panic!("a syncing peer opens with a request")
        };

        // Silent while the request is outstanding.
        assert_eq!(
            requests(&mut peer),
            0,
            "no extra request is sent after the answer"
        );

        let mut replies = Vec::new();
        peer.on_message(
            &Message {
                magic: peer.magic,
                body: Body::SyncReply { token },
            },
            &mut replies,
        );
        assert_eq!(
            requests(&mut peer),
            1,
            "the next round trip must not wait out the resend cadence"
        );
        assert_eq!(peer.state(), PeerState::Syncing, "one trip of several");
    }

    /// A rematch builds a fresh session while the peer may still be sending
    /// for the previous match. A leftover packet that happens to arrive
    /// first must not become the session this one pairs with: it would drop
    /// every packet of the peer's new session as foreign, forever.
    #[test]
    fn a_leftover_packet_from_the_previous_match_does_not_block_the_handshake() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = syncing_peer();
        let previous_match = peer.magic.wrapping_add(1);
        let mut replies = Vec::new();
        peer.on_message(
            &Message {
                magic: previous_match,
                body: Body::Input(transport::InputPacket {
                    start_frame: Frame::new(40),
                    ack_frame: Some(Frame::new(39)),
                    inputs: vec![test_game::TestInput(7)],
                }),
            },
            &mut replies,
        );

        for _ in 0..super::SYNC_ROUNDTRIPS {
            let (out, _) = peer.tick(Frame::NULL);
            // An answered trip releases the next request at once, so a
            // missing one means the last reply was dropped.
            let Some(Body::SyncRequest { token }) = out.first().map(|message| message.body.clone())
            else {
                break;
            };
            peer.on_message(
                &Message {
                    // The library lets each peer pick its own nonce.
                    magic: peer.magic ^ 0xffff,
                    body: Body::SyncReply { token },
                },
                &mut replies,
            );
        }

        assert_eq!(
            peer.state(),
            PeerState::Running,
            "the handshake with the peer's current session never completed"
        );
    }

    /// A session that gave up on its peer must not keep answering sync
    /// requests: it can never latch, so an answer only invites a
    /// handshake it cannot finish.
    #[test]
    fn a_disconnected_peer_that_never_latched_stops_answering_requests() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = syncing_peer();
        for _ in 0..=super::DISCONNECT_TIMEOUT_TICKS {
            peer.tick(Frame::NULL);
        }
        assert_eq!(
            peer.state(),
            PeerState::Disconnected,
            "a peer that never latched is disconnected"
        );

        let mut replies = Vec::new();
        peer.on_message(
            &Message {
                magic: peer.magic,
                body: Body::SyncRequest { token: 1 },
            },
            &mut replies,
        );

        assert!(replies.is_empty(), "answered a request after giving up");
    }

    /// Before the latch, a reply that echoes a spent token is the same sign
    /// of a wedged handshake as after it, and is counted the same way.
    #[test]
    fn a_stale_reply_before_the_latch_is_counted() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = syncing_peer();
        let mut replies = Vec::new();
        peer.on_message(
            &Message {
                magic: peer.magic,
                body: Body::SyncReply {
                    token: peer.sync_token.wrapping_add(1),
                },
            },
            &mut replies,
        );

        assert_eq!(
            peer.stale_token_drops, 1,
            "a stale reply before the latch is counted as a stale drop"
        );
    }

    fn running_peer() -> PeerProtocol<TestGame> {
        let mut peer = syncing_peer();
        peer.remote_magic = Some(0x1111_2222);
        peer.state = PeerState::Running;
        peer
    }

    fn input_packet(start: i32, inputs: &[i32]) -> Message<test_game::TestInput> {
        Message {
            magic: 0x1111_2222,
            body: Body::Input(transport::InputPacket {
                start_frame: Frame::new(start),
                ack_frame: None,
                inputs: inputs.iter().copied().map(test_game::TestInput).collect(),
            }),
        }
    }

    /// A peer chooses the frame of its packet, so a run that would pass the last frame number is not
    /// a run: its frames would repeat, and the rollback engine takes them in order.
    #[test]
    fn a_run_that_would_pass_the_last_frame_is_dropped_not_repeated() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        let mut replies = Vec::new();

        let (inputs, _) = peer.on_message(&input_packet(i32::MAX, &[1, 2]), &mut replies);

        let frames: Vec<i32> = inputs.iter().map(|(frame, _)| frame.get()).collect();
        assert!(
            frames
                .windows(2)
                .all(|pair| i64::from(pair[1]) == i64::from(pair[0]) + 1),
            "the frames handed on are one after the other, got {frames:?}"
        );
    }

    /// The delay is the sender's own, and a peer does not know it: a peer of a longer input delay than ours sends its first input at a
    /// later frame, and we must take it, not drop it for ever.
    #[test]
    fn a_first_packet_of_a_peer_with_a_longer_input_delay_is_taken() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        let mut replies = Vec::new();

        let (inputs, _) = peer.on_message(&input_packet(5, &[1]), &mut replies);

        assert_eq!(
            inputs.len(),
            1,
            "a first packet at frame 5 is taken whatever delay this end has"
        );
        assert_eq!(
            peer.received_through(),
            Some(Frame::new(5)),
            "and it counts as received"
        );
    }

    /// A first packet is exempt from the hole check only as far as the input queue fills the frames below it: a start more than a ring of frames
    /// past frame 0 is one that the queue drops, and it must not count as received.
    #[test]
    fn a_first_packet_more_than_a_ring_past_frame_zero_is_dropped_and_one_at_the_ring_is_taken() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut far = running_peer();
        let mut at = running_peer();
        let mut replies = Vec::new();
        let ring = i32::try_from(QUEUE_LEN).expect("the ring length is small");

        let (past, _) = far.on_message(&input_packet(ring + 1, &[1]), &mut replies);
        let (taken, _) = at.on_message(&input_packet(ring, &[1]), &mut replies);

        assert!(past.is_empty(), "one frame past the ring is dropped");
        assert_eq!(
            far.received_through(),
            None,
            "a dropped packet is not a received frame"
        );
        assert_eq!(
            taken.len(),
            1,
            "a start at the ring is taken, as the queue fills it"
        );
    }

    /// A peer that went quiet past the timeout is gone for this session. A packet of its session that arrives
    /// later yields no input, which would land behind the window that the survivors have run on, and
    /// does not reset the silence.
    #[test]
    fn a_disconnected_peer_yields_no_input_and_does_not_reset_its_silence() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        peer.state = PeerState::Disconnected;
        peer.silent_ticks = 700;
        let mut replies = Vec::new();

        let (inputs, events) = peer.on_message(&input_packet(0, &[1, 2]), &mut replies);

        assert!(
            inputs.is_empty(),
            "a disconnected peer yields no input, got {inputs:?}"
        );
        assert!(events.is_empty(), "and no event: {events:?}");
        assert_eq!(peer.silent_ticks, 700, "its silence is not reset");
        assert_eq!(
            peer.received_through(),
            None,
            "and no frame counts as received"
        );
    }

    /// Both ends report a differing checksum in either arrival order: when the peer's arrives before ours is published it
    /// is kept, and compared when ours is.
    #[test]
    fn a_checksum_that_arrives_before_ours_is_kept_and_a_difference_is_reported() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        let mut replies = Vec::new();
        let theirs: Message<test_game::TestInput> = Message {
            magic: 0x1111_2222,
            body: Body::Checksum {
                frame: Frame::new(8),
                checksum: 5,
            },
        };

        let (_, at_arrival) = peer.on_message(&theirs, &mut replies);
        let _ = peer.checksum_message(Frame::new(8), 6);
        let (_, at_tick) = peer.tick(Frame::new(9));

        assert!(at_arrival.is_empty(), "nothing to compare with yet");
        assert_eq!(
            at_tick,
            vec![PeerEvent::Desync {
                frame: Frame::new(8),
                local: 6,
                remote: 5
            }],
            "the difference is reported when ours is published"
        );
    }

    #[test]
    fn a_checksum_that_matches_is_not_reported_in_either_order() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut first = running_peer();
        let mut second = running_peer();
        let mut replies = Vec::new();
        let theirs: Message<test_game::TestInput> = Message {
            magic: 0x1111_2222,
            body: Body::Checksum {
                frame: Frame::new(8),
                checksum: 5,
            },
        };

        let _ = first.checksum_message(Frame::new(8), 5);
        let (_, ours_first) = first.on_message(&theirs, &mut replies);
        let (_, theirs_first) = second.on_message(&theirs, &mut replies);
        let _ = second.checksum_message(Frame::new(8), 5);
        let (_, after) = second.tick(Frame::new(9));

        assert!(
            ours_first.is_empty() && theirs_first.is_empty() && after.is_empty(),
            "no desync"
        );
    }

    /// A peer that is gone for this session sends nothing, so an input queued for it is never drained: it would
    /// grow by one a frame for the rest of the match.
    #[test]
    fn a_disconnected_peer_keeps_no_input_for_delivery() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        peer.state = PeerState::Disconnected;

        for frame in 0..100 {
            peer.send_input(Frame::new(frame), test_game::TestInput(frame));
        }

        assert!(
            peer.pending.is_empty(),
            "nothing is kept for a peer that is gone, got {}",
            peer.pending.len()
        );
    }

    /// Unacked inputs that do not fit one packet are sent oldest first in packets that do, so a long stall does not make a packet
    /// the wire drops for ever.
    #[test]
    fn a_long_run_of_unacked_inputs_goes_out_in_packets_that_fit_the_wire() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        for frame in 0..2000 {
            peer.send_input(Frame::new(frame), test_game::TestInput(frame));
        }

        let first = peer.input_message().expect("something is unacked");

        let size = serde_json::to_string(&first)
            .expect("a packet serializes")
            .len();
        assert!(
            size <= super::INPUT_PACKET_BUDGET,
            "the packet fits the budget: {size} bytes"
        );
        let Body::Input(packet) = &first.body else {
            panic!("an input packet");
        };
        assert_eq!(
            packet.start_frame,
            Frame::new(0),
            "it starts at the oldest unacked frame"
        );
        assert!(
            packet.inputs.len() > 1,
            "and carries several: {}",
            packet.inputs.len()
        );
        peer.last_acked_frame = Frame::new(i32::try_from(packet.inputs.len()).expect("small") - 1);
        let next = peer.input_message().expect("more is unacked");
        let Body::Input(second) = &next.body else {
            panic!("an input packet");
        };
        assert_eq!(
            second.start_frame,
            Frame::new(i32::try_from(packet.inputs.len()).expect("small")),
            "the next packet continues after the ack"
        );
    }

    /// A run of eight unacked inputs or fewer is one packet with all of them, and the oldest nine-or-more that do not fit are cut as before.
    #[test]
    fn a_short_run_of_unacked_inputs_is_sent_whole() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer = running_peer();
        for frame in 0..super::UNMEASURED_RUN {
            peer.send_input(
                Frame::new(i32::try_from(frame).expect("small")),
                test_game::TestInput(7),
            );
        }

        let message = peer.input_message().expect("something is unacked");

        let Body::Input(packet) = &message.body else {
            panic!("an input packet");
        };
        assert_eq!(
            packet.inputs.len(),
            super::UNMEASURED_RUN,
            "all of the short run"
        );
    }

    /// A game whose input is large: 32 numbers, about 650 bytes of JSON each at the largest.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
    struct BigInput([u64; 32]);

    #[derive(Clone)]
    struct BigGame;

    impl Config for BigGame {
        type Input = BigInput;
        type State = test_game::TestState;
        type Address = String;
    }

    /// A short run is sent unmeasured only when the inputs are small: a run of eight inputs of 650 bytes is past the wire limit, and a packet past it is dropped for
    /// ever, since the peer then never acks.
    #[test]
    fn a_short_run_of_large_inputs_is_still_cut_to_fit_the_wire() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer: PeerProtocol<BigGame> =
            PeerProtocol::new("peer".to_owned(), PlayerHandle::new(1), 0xabcd_1234);
        peer.remote_magic = Some(0x1111_2222);
        peer.state = PeerState::Running;
        for frame in 0..super::UNMEASURED_RUN {
            peer.send_input(
                Frame::new(i32::try_from(frame).expect("small")),
                BigInput([u64::MAX; 32]),
            );
        }

        let message = peer.input_message().expect("something is unacked");

        let size = serde_json::to_string(&message).expect("serializes").len();
        assert!(
            size <= super::INPUT_PACKET_BUDGET,
            "the packet fits the budget: {size} bytes"
        );
        let Body::Input(packet) = &message.body else {
            panic!("an input packet");
        };
        assert!(
            !packet.inputs.is_empty() && packet.inputs.len() < super::UNMEASURED_RUN,
            "some of the run, not all of it: {}",
            packet.inputs.len()
        );
    }

    /// An input type whose values vary in size: a run whose first input is small and a later one is large is cut to fit, so the size of the
    /// run is the sum of the sizes of its inputs and not the size of the first one times the count.
    #[test]
    fn a_short_run_with_a_small_first_input_and_large_later_ones_is_cut_to_fit_the_wire() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut peer: PeerProtocol<BigGame> =
            PeerProtocol::new("peer".to_owned(), PlayerHandle::new(1), 0xabcd_1234);
        peer.remote_magic = Some(0x1111_2222);
        peer.state = PeerState::Running;
        peer.send_input(Frame::new(0), BigInput([0; 32]));
        for frame in 1..super::UNMEASURED_RUN {
            peer.send_input(
                Frame::new(i32::try_from(frame).expect("small")),
                BigInput([u64::MAX; 32]),
            );
        }

        let message = peer.input_message().expect("something is unacked");

        let size = serde_json::to_string(&message).expect("serializes").len();
        assert!(
            size <= super::INPUT_PACKET_BUDGET,
            "the packet fits the budget: {size} bytes"
        );
    }
}
