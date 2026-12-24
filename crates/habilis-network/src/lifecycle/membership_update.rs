//! The **membership layer**: pure roster transitions. Decides what an
//! inbound message means for the peer roster (`peers` /
//! `quiet`) — first-sight, return-from-quiet, departure — without any
//! transport, presentation, or surfacing concern. See the Concept
//! Glossary in AGENTS.md for the layer split.

use crate::daemon::state::{EventLoopState, LiveRun};
use crate::lifecycle::heartbeat;
use crate::lifecycle::run_step::{RunStep, Stamps};
use crate::protocol::{AuthorKey, MessageKind, PresenceSubtype, UnixSecs, Verified};
use crate::util::clock::Instant;
use crate::util::tuning::{self, ALIVE_INTERVAL};
use std::collections::HashMap;
use std::time::Duration;

/// Summary of how a newly received message changes our view of the
/// sender's membership. Computed from the message kind + current state
/// as a pure function; applied afterwards by the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MembershipUpdate {
    /// The message proves no presence: a key that said goodbye signed it, or it is a copy of a
    /// frame of a quiet peer that does not prove the peer is back. It adds the sender to nothing
    /// and surfaces no arrival.
    Stale,
    /// The sender was in `quiet` (evicted as silent) and this message proves they're back.
    /// Triggers `peer_return` output and re-inclusion in `peers`. A peer that is back has lost
    /// our address as a newcomer has, so it is greeted as one.
    Returned,
    /// This is the first time we've seen this author, and the message proves presence. Gates the
    /// state-file write and the `has joined` line.
    JoinedNew,
    /// The sender is in the roster already, or the message adds it to nothing.
    Present,
}

impl MembershipUpdate {
    /// The message proves no presence.
    pub(crate) fn stale(self) -> bool {
        self == Self::Stale
    }

    /// The message brings a quiet peer back.
    pub(crate) fn returned(self) -> bool {
        self == Self::Returned
    }

    /// The message puts its sender in the roster as a newcomer or as a peer that is back: both are
    /// greeted, owed the backfill and shown our `PeerInfo`.
    pub(crate) fn enters_roster(self) -> bool {
        matches!(self, Self::Returned | Self::JoinedNew)
    }
}

/// Our clock and the alive timeout, with the quiet TTL, that a frame stamp is read against, read once: a frame is judged against one
/// moment, not two reads of the clock on either side of a stamp bound.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FreshnessBounds {
    now: UnixSecs,
    alive_timeout: Duration,
}

impl FreshnessBounds {
    /// Our clock now, with the quiet TTL and the alive timeout in force.
    pub(crate) fn current() -> Self {
        Self::at(UnixSecs::now(), tuning::alive_timeout())
    }

    /// The bounds at `now`, with the quiet TTL and the alive timeout `alive_timeout`.
    pub(crate) fn at(now: UnixSecs, alive_timeout: Duration) -> Self {
        Self { now, alive_timeout }
    }

    /// Whether `timestamp` is ahead of our clock by more than the quiet TTL. That is no clock skew of an
    /// honest peer: a signed frame like that would pass the lower bound of `proves_presence` for as
    /// long as its stamp stays above it, and it would freeze any watermark that it moves.
    pub(crate) fn is_far_ahead(self, timestamp: UnixSecs) -> bool {
        timestamp > self.now + heartbeat::QUIET_TTL
    }

    /// Whether a frame proves that its author is alive now. A `left` never does. A frame of a live
    /// kind does when it was stamped within the quiet TTL: after that time nothing remembers a silent
    /// peer, so a relay can re-send its last frame as if it were news, and that frame is older than
    /// the TTL. The bound is wide on purpose: a new peer with a slow clock still arrives on its first
    /// live frame. A frame of any other kind (peer info, the durable state and meta slices) does only when it was stamped within one alive timeout: a relay or a backfill
    /// answer re-sends stored frames of any author, a dead one too, and those are old. A frame
    /// stamped within the timeout says that its author was alive within the timeout, which is all
    /// that the timeout asks.
    pub(crate) fn proves_presence(self, kind: &MessageKind, timestamp: UnixSecs) -> bool {
        if self.is_far_ahead(timestamp) {
            return false;
        }
        match kind {
            MessageKind::Presence {
                subtype: PresenceSubtype::Left,
            } => false,
            MessageKind::App { .. }
            | MessageKind::Presence {
                subtype: PresenceSubtype::Alive | PresenceSubtype::Joined,
            }
            | MessageKind::Ping
            | MessageKind::Pong { .. } => timestamp > self.now - heartbeat::QUIET_TTL,
            MessageKind::PeerInfo
            | MessageKind::ProofRequest { .. }
            | MessageKind::State
            | MessageKind::Meta
            | MessageKind::LinkState
            | MessageKind::SliceRoot { .. }
            | MessageKind::SlicePull { .. }
            | MessageKind::SlicePageRequest { .. }
            | MessageKind::SlicePage { .. }
            | _ => timestamp > self.now - self.alive_timeout,
        }
    }
}

/// Whether a frame is of a kind that a peer sends only while it runs: an app message, an
/// `alive`, a `joined`, a ping or a pong. A `left` is not.
pub(crate) fn is_live_kind(kind: &MessageKind) -> bool {
    match kind {
        MessageKind::App { .. }
        | MessageKind::Presence {
            subtype: PresenceSubtype::Alive | PresenceSubtype::Joined,
        }
        | MessageKind::Ping
        | MessageKind::Pong { .. } => true,
        MessageKind::Presence {
            subtype: PresenceSubtype::Left,
        }
        | MessageKind::PeerInfo
        | MessageKind::ProofRequest { .. }
        | MessageKind::State
        | MessageKind::Meta
        | MessageKind::LinkState
        | MessageKind::SliceRoot { .. }
        | MessageKind::SlicePull { .. }
        | MessageKind::SlicePageRequest { .. }
        | MessageKind::SlicePage { .. }
        | _ => false,
    }
}

/// Whether a frame stamped `timestamp` is stamped after the newest frame that we heard from the
/// quiet peer `key`. A copy of a frame that a relay held carries the stamp of that frame or an older
/// one, so it is not news. Both stamps come from the clock of the author, so a constant skew
/// between that clock and ours cancels. With no stamp on record every frame is news.
fn stamped_after_last_heard(key: AuthorKey, timestamp: UnixSecs, state: &EventLoopState) -> bool {
    state
        .peer_stamp
        .get(&key)
        .is_none_or(|newest| timestamp > *newest)
}

/// The number of frames that must rise in a row from a base below the newest stamp before a quiet
/// peer returns. One replayed frame, or one frame repeated, never gets there. Three is the least
/// that tells a clock that stepped back (a peer that keeps sending) from a relay that re-sends one
/// or two old frames.
pub(crate) const STEP_BACK_FRAMES: u8 = 3;

/// A frame of a quiet peer counts toward a step back only if it arrives this long after the last
/// one that counted, on our clock. A live peer sends a frame every alive interval, so half of it
/// is met in a second or two; a relay that answers a backfill request sends its frames in one
/// burst, so only the first counts.
pub(crate) fn step_back_spacing() -> Duration {
    ALIVE_INTERVAL / 2
}

/// A run is dropped when the next frame comes later than this after the one before, on our clock:
/// a live peer sends a frame every alive interval, so three intervals leave room for one lost
/// frame. A relay that re-sends old frames of a dead peer one by one, minutes apart, never keeps
/// a run alive.
pub(super) fn step_back_window() -> Duration {
    ALIVE_INTERVAL * 3
}

/// Count a live frame of the quiet peer `key` that proves presence but is stamped at or below the
/// newest stamp on record. The clock of the author may have stepped back (a laptop that woke, a
/// clock that was set right): then its stamps rise from a lower base and never pass the old stamp,
/// which would hide a live peer. The run is the one of [`note_live_run`], kept apart from it:
/// when [`STEP_BACK_FRAMES`] paced frames have counted, the old stamp is dropped and the next
/// check lets the peer return. Returns whether the run is complete.
fn note_step_back(key: AuthorKey, timestamp: UnixSecs, state: &mut EventLoopState) -> bool {
    if !advance_run(&mut state.clock_evidence.step_back, key, timestamp) {
        return false;
    }
    state.clock_evidence.step_back.remove(&key);
    true
}

/// Decide what a message from `author` means for our peer
/// tracking. Pure: takes `&` refs, no side effects.
///
/// `Left` never counts as a join (even on first sight), because a
/// farewell is not an arrival. Everything else (including `Alive`,
/// `Msg`, `PeerInfo`) participates in self-heal: if we
/// haven't seen the peer before, we treat the message as proof of
/// presence.
///
/// One rule decides a return: a quiet peer is back only when the frame proves presence (see
/// [`FreshnessBounds::proves_presence`]) and is stamped after the newest frame heard from the peer (see
/// [`stamped_after_last_heard`]). Any other frame of a quiet peer is stale (see
/// [`MembershipUpdate::stale`]).
#[cfg(test)]
pub(crate) fn compute(
    kind: &MessageKind,
    key: AuthorKey,
    timestamp: UnixSecs,
    state: &EventLoopState,
) -> MembershipUpdate {
    compute_proving(
        FreshnessBounds::current().proves_presence(kind, timestamp),
        kind,
        key,
        timestamp,
        state,
    )
}

/// `compute` for a frame whose [`FreshnessBounds::proves_presence`] the caller already read.
fn compute_proving(
    proves: bool,
    kind: &MessageKind,
    key: AuthorKey,
    timestamp: UnixSecs,
    state: &EventLoopState,
) -> MembershipUpdate {
    let standing = if state.quiet.contains(&key) {
        RosterStanding::Quiet
    } else if state.peers.contains(&key) {
        RosterStanding::Known
    } else {
        RosterStanding::Unknown
    };
    MembershipUpdate::of(UpdateFacts {
        standing,
        proves,
        after_last_heard: stamped_after_last_heard(key, timestamp, state),
        class: FrameClass::of(kind),
    })
}

/// Where a sender stands in the roster before a frame of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RosterStanding {
    /// The sender went quiet and can return.
    Quiet,
    /// The sender is in the roster.
    Known,
    /// The roster knows nothing of the sender.
    Unknown,
}

/// The part of a frame kind that decides whether a frame can put its sender in the roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameClass {
    /// A `left`, a durable state event or a slice frame: none of them marks a peer present. A `left` is an explicit departure,
    /// and the backfill replays durable state whose author may have long since left: resurrecting that author would forge
    /// membership.
    Durable,
    /// A frame that a peer sends while it runs.
    Live,
}

impl FrameClass {
    /// The class of a frame kind.
    pub(crate) fn of(kind: &MessageKind) -> Self {
        match kind {
            MessageKind::Presence {
                subtype: PresenceSubtype::Left,
            }
            | MessageKind::State
            | MessageKind::Meta
            | MessageKind::SliceRoot { .. }
            | MessageKind::SlicePull { .. }
            | MessageKind::SlicePageRequest { .. }
            | MessageKind::SlicePage { .. } => Self::Durable,
            MessageKind::App { .. }
            | MessageKind::Presence {
                subtype: PresenceSubtype::Alive | PresenceSubtype::Joined,
            }
            | MessageKind::PeerInfo
            | MessageKind::Ping
            | MessageKind::Pong { .. }
            | MessageKind::ProofRequest { .. }
            | MessageKind::LinkState
            | _ => Self::Live,
        }
    }
}

/// The facts that decide what a frame does to the roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UpdateFacts {
    /// Where the sender stands in the roster.
    pub(crate) standing: RosterStanding,
    /// The frame proves that its sender is alive now.
    pub(crate) proves: bool,
    /// The frame is stamped after the newest frame that we heard from the sender.
    pub(crate) after_last_heard: bool,
    /// What kind of frame it is.
    pub(crate) class: FrameClass,
}

impl MembershipUpdate {
    /// What a frame does to the roster. A quiet sender returns only on a frame that proves presence and is stamped after the
    /// last frame that we heard from it: any other frame of a quiet sender is stale. A sender that the roster does not know
    /// joins only on a live frame that proves presence: a first contact on an old durable frame, or on a frame that proves
    /// nothing, is no arrival. Everything else leaves the roster as it is.
    pub(crate) fn of(facts: UpdateFacts) -> Self {
        match facts.standing {
            RosterStanding::Quiet if facts.proves && facts.after_last_heard => Self::Returned,
            RosterStanding::Quiet => Self::Stale,
            RosterStanding::Unknown if facts.class == FrameClass::Live && facts.proves => {
                Self::JoinedNew
            }
            RosterStanding::Known | RosterStanding::Unknown => Self::Present,
        }
    }
}

/// [`compute`] for a verified message, plus the one rule that needs the key's history: a message
/// signed by a key that said goodbye is stale at any timestamp. That includes a second copy of the
/// goodbye itself: the first one recorded the key. A key is minted per run, so a key that left never
/// speaks again, and nothing else is needed to tell a replay of an old run from a new one.
#[cfg(test)]
pub(crate) fn compute_for(message: &Verified, state: &EventLoopState) -> MembershipUpdate {
    let proves = FreshnessBounds::current().proves_presence(&message.kind, message.timestamp);
    compute_for_proving(proves, message, state)
}

/// `compute_for` for a frame whose [`FreshnessBounds::proves_presence`] the caller already read: the receive path
/// reads the clock once per frame, because two reads on either side of a stamp bound could
/// disagree.
fn compute_for_proving(
    proves: bool,
    message: &Verified,
    state: &EventLoopState,
) -> MembershipUpdate {
    if state.key_said_goodbye(message.key()) {
        return MembershipUpdate::Stale;
    }
    compute_proving(
        proves,
        &message.kind,
        message.key(),
        message.timestamp,
        state,
    )
}

/// How far the stamps of a run may drift from our clock, from one counted frame to the next. The
/// stamps are whole seconds and a frame can wait in a queue, so a live peer is a few seconds off.
pub(super) const RUN_PACE_TOLERANCE: Duration = Duration::from_secs(5);

/// Count a live frame that is stamped before our join. Say whether its sender is sending now. One such frame looks
/// like backlog. A run does not: [`STEP_BACK_FRAMES`] frames of one key, each arriving
/// [`step_back_spacing`] after the one before and no later than [`step_back_window`], with a
/// stamp that is later by the time that passed on our clock (within [`RUN_PACE_TOLERANCE`]). A
/// backlog burst arrives in one moment, a backfill answer sends its frames in a burst
/// and not at the pace of the clock that made them, and a run that breaks starts again.
///
/// Limit: a relay that replays at least [`STEP_BACK_FRAMES`] frames of a peer that stopped, one by
/// one, in real time, shows that peer for up to one alive timeout. The step-back path has the
/// same limit.
pub(crate) fn note_live_run(message: &Verified, proves: bool, state: &mut EventLoopState) -> bool {
    if !is_live_kind(&message.kind) || !proves {
        return false;
    }
    advance_run(
        &mut state.clock_evidence.live_run,
        message.key(),
        message.timestamp,
    )
}

/// Whether the session of `message` is heard live: the only state in which its proof can bind a nickname.
/// A session gets there with a frame stamped at or after our join, this one or an earlier one, or with a run
/// of live frames at the pace of our clock (a sender whose clock is behind ours). Before that, its frames can
/// be the replay of a session that is gone.
pub(crate) fn heard_live(message: &Verified, state: &EventLoopState) -> bool {
    let key = message.key();
    let since_join = |stamp: UnixSecs| state.is_surfaceable(stamp);
    let stamped_since = state.peer_stamp.get(&key).copied().is_some_and(since_join);
    let run = state.clock_evidence.live_run.get(&key);
    since_join(message.timestamp)
        || stamped_since
        || run.is_some_and(|run| run.count >= STEP_BACK_FRAMES)
}

/// Count the live frame of `key` stamped `timestamp` in `runs`, and say whether the run has
/// [`STEP_BACK_FRAMES`] frames at the pace of our clock.
fn advance_run(
    runs: &mut HashMap<AuthorKey, LiveRun>,
    key: AuthorKey,
    timestamp: UnixSecs,
) -> bool {
    let now = Instant::now();
    let start = LiveRun {
        last: timestamp,
        at: now,
        count: 1,
    };
    let Some(run) = runs.get_mut(&key) else {
        runs.insert(key, start);
        return false;
    };
    let waited = now.duration_since(run.at);
    match RunStep::of(
        Stamps {
            last: run.last,
            next: timestamp,
        },
        waited,
    ) {
        RunStep::Restart => {
            *run = start;
            false
        }
        RunStep::Hold => run.count >= STEP_BACK_FRAMES,
        RunStep::Advance => {
            run.last = timestamp;
            run.at = now;
            run.count = RunStep::grown(run.count);
            run.count >= STEP_BACK_FRAMES
        }
    }
}

/// [`compute_for`] for the receive path, which may also complete a step back (see
/// [`note_step_back`]): a live frame of a quiet peer, stale only because its stamp is not after
/// the newest one on record, that closes a run of rising frames drops the old stamp, and the
/// update is computed again. A key that said goodbye never returns this way. A live peer whose
/// clock steps back drops its stamps the same way, so that its nickname follows its frames.
#[cfg(test)]
pub(crate) fn compute_observed(message: &Verified, state: &mut EventLoopState) -> MembershipUpdate {
    let proves = FreshnessBounds::current().proves_presence(&message.kind, message.timestamp);
    compute_observed_proving(message, proves, state)
}

/// `compute_observed` for a frame whose [`FreshnessBounds::proves_presence`] the receive path already read.
pub(crate) fn compute_observed_proving(
    message: &Verified,
    proves: bool,
    state: &mut EventLoopState,
) -> MembershipUpdate {
    let update = compute_for_proving(proves, message, state);
    let key = message.key();
    let steps_back: bool = update.stale()
        && state.quiet.contains(&key)
        && !state.key_said_goodbye(key)
        && proves
        && is_live_kind(&message.kind);
    if steps_back && note_step_back(key, message.timestamp, state) {
        drop_stamps(key, state);
        return compute_for_proving(proves, message, state);
    }
    // A live peer steps its clock back too. Its frames stay behind the stamps on record and refresh
    // the sweep, but they would not set a nickname until they pass those stamps.
    let live_steps_back: bool = !update.stale()
        && state.peers.contains(&key)
        && proves
        && is_live_kind(&message.kind)
        && !stamped_after_last_heard(key, message.timestamp, state);
    if live_steps_back && note_step_back(key, message.timestamp, state) {
        drop_stamps(key, state);
    }
    update
}

/// Drop the stamps on record for `key`, once a run of paced frames has shown that its clock stepped
/// back: the presence stamp and the stamp of its nickname both belong to the old base.
fn drop_stamps(key: AuthorKey, state: &mut EventLoopState) {
    state.peer_stamp.remove(&key);
    state.clock_evidence.name_stamp.remove(&key);
}

/// Whether the frame leaves its sender in the roster: the frame proves presence and the sender is in it already, or
/// is about to be put there (new, or back from quiet). A frame that proves none (a stored copy, an old frame, a key
/// that said goodbye) leaves nobody in it. Read before [`observe`](super::observe), it says what the roster
/// will hold afterwards, with no change to the state.
pub(crate) fn leaves_sender_in_roster(message: &Verified, state: &EventLoopState) -> bool {
    let proves = FreshnessBounds::current().proves_presence(&message.kind, message.timestamp);
    let update = compute_for_proving(proves, message, state);
    !update.stale() && (update.enters_roster() || state.peers.contains(&message.key()))
}

/// Apply a membership update to the mutable state. Mirror of the
/// pure `compute`: all side effects live here so tests of `compute`
/// remain free of any mutation.
pub(crate) fn apply(update: MembershipUpdate, key: AuthorKey, state: &mut EventLoopState) {
    if update.returned() {
        state.quiet.remove(&key);
        // A peer that is back is not quiet any more: its old recency must not make the sweep read
        // it as a peer that outlived the quiet TTL.
        state.quiet_since.end(&key);
    }
    if update.enters_roster() {
        state.peers.insert(key);
        state.promote_stored_proof(key);
        // A key that lapsed lost its known endpoint in the sweep, and keeps its dial hint. Back in
        // the roster with no new `PeerInfo`, it is re-bridged again (habilis-network#69). The
        // rendezvous is never a known endpoint, as in `handle_peer_info`: a node that let go of it
        // must not dial it on a resubscribe.
        if let Some(address) = state.address_of(&key)
            && state.rendezvous_id != Some(address.id)
        {
            state.known_endpoints.insert(address.id);
        }
        state.apply_pending_seal_key(key, Instant::now());
        state.write_peer_count();
        tracing::debug!(
            key = %key,
            returned = update.returned(),
            enters_roster = update.enters_roster(),
            peers = state.peers.len(),
            "roster changed"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::daemon::state::EventLoopState;
    use crate::protocol::Nickname;
    use crate::testing::{fresh_state, nick, test_key};

    use crate::protocol::identity::Identity;
    use crate::protocol::{AuthorKey, MeshId, Message, MessageBody, Verified};

    use std::collections::HashSet;
    use std::time::Duration;

    use iroh::{EndpointId, SecretKey};

    use crate::util::clock::Instant;

    use super::{
        MembershipUpdate, MessageKind, PresenceSubtype, STEP_BACK_FRAMES, UnixSecs, apply, compute,
        compute_for, compute_observed,
    };

    #[test]
    fn first_time_seeing_author_is_joined_new() {
        let _guard = ::habilis_network_test_tracing::init();
        let state = fresh_state();
        let update = compute(
            &MessageKind::app_broadcast("app_msg"),
            test_key("swift-cedar"),
            UnixSecs::now(),
            &state,
        );
        assert!(
            update.enters_roster(),
            "a first message from a new author is joined_new"
        );
        assert!(
            !update.returned(),
            "a first message from a new author is not a return"
        );
    }

    #[test]
    fn known_author_is_not_joined_new() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.peer_for_test("swift-cedar");
        let update = compute(
            &MessageKind::app_broadcast("app_msg"),
            test_key("swift-cedar"),
            UnixSecs::from(0),
            &state,
        );
        assert!(!update.enters_roster(), "a known author is not joined_new");
        assert!(!update.returned(), "a known author is not a return");
    }

    #[test]
    fn left_is_never_joined_new() {
        let _guard = ::habilis_network_test_tracing::init();
        let state = fresh_state();
        let update = compute(
            &MessageKind::Presence {
                subtype: PresenceSubtype::Left,
            },
            test_key("swift-cedar"),
            UnixSecs::from(0),
            &state,
        );
        assert!(
            !update.enters_roster(),
            "a left message is never joined_new"
        );
    }

    #[test]
    fn quiet_peer_message_marks_returned() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.quiet_for_test("swift-cedar");
        let update = compute(
            &MessageKind::app_broadcast("app_msg"),
            test_key("swift-cedar"),
            UnixSecs::now(),
            &state,
        );
        assert!(
            update.returned(),
            "a message from a quiet peer marks it returned"
        );
        assert!(
            update.enters_roster(),
            "a message from a quiet peer is joined_new too"
        ); // not in peers yet
    }

    #[test]
    fn alive_from_unknown_author_is_joined_new() {
        // Regression: Alive keepalives must self-heal membership.
        let _guard = ::habilis_network_test_tracing::init();
        let state = fresh_state();
        let update = compute(
            &MessageKind::Presence {
                subtype: PresenceSubtype::Alive,
            },
            test_key("swift-cedar"),
            UnixSecs::now(),
            &state,
        );
        assert!(
            update.enters_roster(),
            "an alive frame from an unknown author is joined_new"
        );
    }

    #[test]
    fn apply_inserts_into_peers_on_joined_new() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let update = MembershipUpdate::JoinedNew;
        apply(update, test_key("swift-cedar"), &mut state);
        assert!(
            state.peers.contains(&test_key("swift-cedar")),
            "applying a joined_new update inserts the peer"
        );
    }

    #[test]
    fn apply_removes_from_quiet_on_returned() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.quiet_for_test("swift-cedar");
        let update = MembershipUpdate::Returned;
        apply(update, test_key("swift-cedar"), &mut state);
        assert!(
            !state.quiet.contains(&test_key("swift-cedar")),
            "applying a returned update removes the peer from quiet"
        );
        assert!(
            state.peers.contains(&test_key("swift-cedar")),
            "applying a returned update puts the peer in the roster"
        );
    }

    /// A proof that the table holds for `key` before `key` is in the roster, so nothing trusts it.
    fn state_holding_a_proof_of(key: AuthorKey) -> (EventLoopState, EndpointId) {
        let mut state = fresh_state();
        let endpoint = SecretKey::generate().public();
        state
            .proven_endpoints
            .insert(key, endpoint, UnixSecs::now(), &HashSet::new(), |_| true);
        assert_eq!(
            state.proven_endpoints.trusted(&key),
            None,
            "a key outside the roster is not trusted"
        );
        (state, endpoint)
    }

    #[test]
    fn a_new_peer_with_a_stored_proof_is_trusted_when_it_joins() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = test_key("swift-cedar");
        let (mut state, endpoint) = state_holding_a_proof_of(key);
        let update = MembershipUpdate::JoinedNew;
        apply(update, key, &mut state);
        assert_eq!(
            state.proven_endpoints.trusted(&key),
            Some(endpoint),
            "the stored proof makes the trust as soon as the key is in the roster"
        );
    }

    #[test]
    fn a_returning_peer_with_a_stored_proof_is_trusted_when_it_returns() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = test_key("swift-cedar");
        let (mut state, endpoint) = state_holding_a_proof_of(key);
        state.quiet.insert(key);
        let update = MembershipUpdate::Returned;
        apply(update, key, &mut state);
        assert_eq!(
            state.proven_endpoints.trusted(&key),
            Some(endpoint),
            "the stored proof makes the trust when the key returns to the roster"
        );
    }

    /// A quiet peer whose last frame we heard 100 s ago.
    fn quiet_since_100_secs() -> (EventLoopState, Nickname) {
        quiet_since_100_secs_of(test_key("swift-cedar"))
    }

    /// [`quiet_since_100_secs`] for the quiet peer with the key `key`.
    fn quiet_since_100_secs_of(key: AuthorKey) -> (EventLoopState, Nickname) {
        let who = nick("swift-cedar");
        let mut state = fresh_state();
        state.names.insert(key, who.clone());
        state.quiet.insert(key);
        let heard = Instant::now()
            .checked_sub(Duration::from_secs(100))
            .expect("the monotonic clock has run past 100 s since boot");
        state.quiet_since.insert(key, heard);
        // The newest stamp of the peer is the one of its last frame, on its own clock.
        state
            .peer_stamp
            .insert(key, UnixSecs::now() - Duration::from_secs(100));
        (state, who)
    }

    /// A quiet peer is back when a frame proves it is alive and was sent after its silence began.
    /// A copy that a relay held was sent before the silence, whatever its kind, and a frame of a
    /// durable kind proves life only when it is fresh.
    #[test]
    fn a_quiet_peer_returns_only_on_a_frame_sent_after_its_silence() {
        let _guard = ::habilis_network_test_tracing::init();
        let (state, who) = quiet_since_100_secs();
        let now = UnixSecs::now();
        let before = now - Duration::from_secs(200);

        for kind in [
            MessageKind::app_broadcast("app_msg"),
            MessageKind::Presence {
                subtype: PresenceSubtype::Alive,
            },
            MessageKind::PeerInfo,
            MessageKind::State,
            MessageKind::Meta,
        ] {
            let back = compute(&kind, test_key(who.as_str()), now, &state);
            assert!(
                back.returned() && !back.stale(),
                "{kind:?} sent after the silence"
            );
            let copy = compute(&kind, test_key(who.as_str()), before, &state);
            assert!(
                copy.stale() && !copy.returned() && !copy.enters_roster(),
                "{kind:?} sent before the silence"
            );
        }
    }

    /// A copy of the last frame that we heard is not news, whatever the clock of its sender says.
    /// The copy carries the stamp of that frame, so it is not after the newest stamp on record,
    /// and a skew between the clock of the sender and ours cancels in the comparison.
    #[test]
    fn a_replay_of_the_last_frame_heard_does_not_return_a_quiet_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut state, who) = quiet_since_100_secs();
        let heard_at = UnixSecs::now() - Duration::from_secs(100);
        let alive = MessageKind::Presence {
            subtype: PresenceSubtype::Alive,
        };
        let stamps = [
            ("on time", heard_at),
            ("5 s ahead", heard_at + Duration::from_secs(5)),
            ("120 s ahead", heard_at + Duration::from_secs(120)),
            ("5 s behind", heard_at - Duration::from_secs(5)),
            ("120 s behind", heard_at - Duration::from_secs(120)),
        ];
        for (clock, stamp) in stamps {
            state.peer_stamp.insert(test_key(who.as_str()), stamp);
            let replay = compute(&alive, test_key(who.as_str()), stamp, &state);
            assert!(
                replay.stale() && !replay.returned(),
                "a replay of the last frame from a clock {clock}"
            );
        }
    }

    /// A first contact is an arrival only when the frame proves presence. A peer info or a slice
    /// that a relay re-sends from a peer that left an hour ago is no arrival.
    #[test]
    fn an_old_durable_frame_from_an_unknown_peer_is_no_arrival() {
        let _guard = ::habilis_network_test_tracing::init();
        let state = fresh_state();
        let who = nick("swift-cedar");
        let old = UnixSecs::now() - Duration::from_hours(2);
        let kind = MessageKind::PeerInfo;
        let stale_copy = compute(&kind, test_key(who.as_str()), old, &state);
        assert!(
            !stale_copy.enters_roster(),
            "{kind:?} stamped 2 h ago made an arrival"
        );
        let fresh = compute(&kind, test_key(who.as_str()), UnixSecs::now(), &state);
        assert!(fresh.enters_roster(), "{kind:?} stamped now is an arrival");
    }

    /// The clocks of two nodes differ, and the difference changes nothing: a replay is stale and a
    /// fresh frame returns a quiet peer, whether the clock of the peer runs 30 s ahead or behind.
    /// The skew is not a margin: the check compares two stamps of the clock of the peer.
    #[test]
    fn a_clock_30_secs_off_changes_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut state, who) = quiet_since_100_secs();
        let heard_at = UnixSecs::now() - Duration::from_secs(100);
        let alive = MessageKind::Presence {
            subtype: PresenceSubtype::Alive,
        };
        state
            .peer_stamp
            .insert(test_key(who.as_str()), heard_at + Duration::from_secs(30));
        let ahead = compute(
            &alive,
            test_key(who.as_str()),
            heard_at + Duration::from_secs(30),
            &state,
        );
        assert!(
            ahead.stale() && !ahead.returned(),
            "a replay from a clock 30 s ahead"
        );
        state
            .peer_stamp
            .insert(test_key(who.as_str()), heard_at - Duration::from_secs(30));
        let behind = compute(
            &MessageKind::Meta,
            test_key(who.as_str()),
            UnixSecs::now() - Duration::from_secs(30),
            &state,
        );
        assert!(
            behind.returned() && !behind.stale(),
            "a meta change from a clock 30 s behind"
        );
    }

    /// A sender whose clock runs 120 s ahead cannot make a replay of its last frame look like a
    /// return: the replay is stamped as the last frame was, and the stamp is not after itself.
    #[test]
    fn a_replay_from_a_clock_120_secs_ahead_is_stale() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut state, who) = quiet_since_100_secs();
        let heard_at = UnixSecs::now() - Duration::from_secs(100);
        let alive = MessageKind::Presence {
            subtype: PresenceSubtype::Alive,
        };
        state
            .peer_stamp
            .insert(test_key(who.as_str()), heard_at + Duration::from_secs(120));
        let replay = compute(
            &alive,
            test_key(who.as_str()),
            heard_at + Duration::from_secs(120),
            &state,
        );
        assert!(replay.stale() && !replay.returned(), "{replay:?}");
    }

    /// Known limit. A peer that sends only a durable frame (a meta change, a peer info) from a clock
    /// more than one alive timeout behind never proves life against our clock, so such a frame does
    /// not return it. The peer returns on its next `alive`, at most 30 s later.
    #[test]
    #[ignore = "known limit: a durable frame from a clock more than 90 s behind does not prove life; the peer returns on its next alive"]
    fn a_meta_change_from_a_clock_120_secs_behind_returns_a_quiet_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut state, who) = quiet_since_100_secs();
        state.peer_stamp.insert(
            test_key(who.as_str()),
            UnixSecs::now() - Duration::from_secs(100) - Duration::from_secs(120),
        );
        let update = compute(
            &MessageKind::Meta,
            test_key(who.as_str()),
            UnixSecs::now() - Duration::from_secs(120),
            &state,
        );
        assert!(update.returned() && !update.stale(), "{update:?}");
    }

    /// A sender whose clock runs 120 s behind stamps every frame 120 s old on our clock. A live
    /// frame still returns a quiet peer, because it is stamped after the last frame heard from that
    /// clock. A peer that sends only a meta change or a peer info (a durable kind, which proves
    /// life only within one alive timeout of our clock) returns on its next alive, 30 s later.
    #[test]
    fn a_live_frame_from_a_clock_120_secs_behind_returns_a_quiet_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut state, who) = quiet_since_100_secs();
        let heard_at = UnixSecs::now() - Duration::from_secs(100);
        state
            .peer_stamp
            .insert(test_key(who.as_str()), heard_at - Duration::from_secs(120));
        let alive = MessageKind::Presence {
            subtype: PresenceSubtype::Alive,
        };
        let update = compute(
            &alive,
            test_key(who.as_str()),
            UnixSecs::now() - Duration::from_secs(120),
            &state,
        );
        assert!(update.returned() && !update.stale(), "{update:?}");
    }

    /// An instant 20 s before `at`: the next frame of a live peer comes one alive interval later.
    fn back_20_secs(at: Instant) -> Instant {
        at.checked_sub(Duration::from_secs(20))
            .expect("the monotonic clock has run past 20 s since boot")
    }

    /// A quiet peer whose frame is signed by `by` and stamped `at`.
    fn live_frame(who: &Nickname, by: &Identity, at: UnixSecs) -> Verified {
        let mut message = Message::new_alive(&MeshId::from("test"), who);
        message.timestamp = at;
        message.sign(by)
    }

    /// The clock of a peer stepped back (a laptop woke, a clock was set right): the newest stamp on
    /// record is ahead of every new stamp. A peer that keeps sending frames that rise from the new
    /// base returns after `STEP_BACK_FRAMES` of them, each one alive interval apart, so it is not
    /// hidden until its stamps pass the old one. Tested for a step of 1 h and of 120 s.
    #[test]
    fn a_clock_that_stepped_back_returns_after_a_run_of_rising_frames() {
        let _guard = ::habilis_network_test_tracing::init();
        for step in [Duration::from_hours(1), Duration::from_secs(120)] {
            let by = Identity::generate();
            let (mut state, who) = quiet_since_100_secs_of(by.author_key());
            state
                .peer_stamp
                .insert(by.author_key(), UnixSecs::now() + step);
            for index in 0..STEP_BACK_FRAMES {
                let stamp = UnixSecs::now() + Duration::from_secs(u64::from(index) * 20);
                let update = compute_observed(&live_frame(&who, &by, stamp), &mut state);
                let counted = index + 1;
                if counted < STEP_BACK_FRAMES {
                    assert!(
                        update.stale() && !update.returned(),
                        "step {step:?}: frame {counted} of the run returned the peer"
                    );
                    // The next frame comes one alive interval later on our clock.
                    let run = state
                        .clock_evidence
                        .step_back
                        .get_mut(&by.author_key())
                        .expect("the run is on record");
                    run.at = back_20_secs(run.at);
                } else {
                    assert!(
                        update.returned() && !update.stale(),
                        "step {step:?}: the run of {STEP_BACK_FRAMES} frames did not return the peer: {update:?}"
                    );
                }
            }
            assert!(
                !state.peer_stamp.contains_key(&by.author_key()),
                "the old newest stamp is dropped when the peer returns"
            );
        }
    }

    /// A signed frame stamped far ahead of our clock would pass the lower bound for as long as its
    /// stamp stays above it, and put its author in the roster. The bound has an upper side as wide
    /// as the lower one: a frame stamped further ahead than the quiet TTL proves no presence.
    #[test]
    fn a_frame_stamped_far_in_the_future_proves_no_presence() {
        let _guard = ::habilis_network_test_tracing::init();
        let state = fresh_state();
        let who = nick("future-fern");
        let alive = MessageKind::Presence {
            subtype: PresenceSubtype::Alive,
        };
        for kind in [alive, MessageKind::PeerInfo] {
            let far = compute(
                &kind,
                test_key(who.as_str()),
                UnixSecs::now() + Duration::from_hours(2),
                &state,
            );
            assert!(
                !far.enters_roster(),
                "{kind:?} stamped 2 h ahead made an arrival"
            );
            let near = compute(
                &kind,
                test_key(who.as_str()),
                UnixSecs::now() + Duration::from_mins(50),
                &state,
            );
            assert!(
                near.enters_roster(),
                "{kind:?} stamped 50 min ahead is the clock of an honest peer"
            );
        }
    }

    /// What does not return a quiet peer whose newest stamp is ahead: one old frame, the same frame
    /// again and again, and a burst of different frames in one second (what a relay sends when it
    /// answers a backfill request). Only frames that rise and arrive one alive interval apart
    /// count.
    #[test]
    fn a_replay_does_not_pass_for_a_step_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let by = Identity::generate();
        let (mut state, who) = quiet_since_100_secs_of(by.author_key());
        state
            .peer_stamp
            .insert(by.author_key(), UnixSecs::now() + Duration::from_hours(1));
        let one = live_frame(&who, &by, UnixSecs::now());
        for repeat in 0..10 {
            let update = compute_observed(&one, &mut state);
            assert!(
                update.stale() && !update.returned(),
                "the same frame, seen {} times, returned the peer",
                repeat + 1
            );
        }
        for index in 1..=10u64 {
            let stamp = UnixSecs::now() + Duration::from_secs(index * 30);
            let update = compute_observed(&live_frame(&who, &by, stamp), &mut state);
            assert!(
                update.stale() && !update.returned(),
                "burst frame {index}, with no spacing, returned the peer"
            );
        }
    }

    /// Feed `frames` to a quiet peer whose newest stamp is 1 h ahead, one alive interval apart on
    /// our clock, and say whether the peer returned.
    fn run_returns_a_quiet_peer(
        by: &Identity,
        frames: impl Fn(&Nickname, u64) -> Verified,
    ) -> bool {
        let (mut state, who) = quiet_since_100_secs_of(by.author_key());
        state
            .peer_stamp
            .insert(by.author_key(), UnixSecs::now() + Duration::from_hours(1));
        for index in 0..STEP_BACK_FRAMES + 3 {
            let update = compute_observed(&frames(&who, u64::from(index)), &mut state);
            if update.returned() {
                return true;
            }
            if let Some(run) = state.clock_evidence.step_back.get_mut(&by.author_key()) {
                run.at = back_20_secs(run.at);
            }
        }
        false
    }

    /// A durable frame (a card, a state change) is not sent at the pace of a live peer: a relay
    /// that replays durable frames of a stopped peer with rising stamps must not count as a run.
    #[test]
    fn a_run_of_durable_frames_is_no_step_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let by = Identity::generate();
        let returned = run_returns_a_quiet_peer(&by, |who, index| {
            let mut card =
                Message::new_peer_info(&MeshId::from("test"), who, MessageBody::from("{}"));
            card.timestamp = UnixSecs::now() + Duration::from_secs(index * 20);
            card.sign(&by)
        });
        assert!(!returned, "a run of durable frames returned a quiet peer");
    }

    /// The stamps of a live run rise by the time that passed on our clock. A burst of frames whose
    /// stamps rise much faster than our clock is a replay, not a peer that sends now.
    #[test]
    fn an_unpaced_run_of_live_frames_is_no_step_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let by = Identity::generate();
        let returned = run_returns_a_quiet_peer(&by, |who, index| {
            live_frame(who, &by, UnixSecs::now() + Duration::from_secs(index * 120))
        });
        assert!(!returned, "an unpaced run returned a quiet peer");
    }

    /// A slow series of replays is not a step back. A relay can re-send old frames of a dead peer
    /// at any time in the quiet hour. Frames that rise but come far apart on our clock are not
    /// the steady stream of a live peer, so each one starts the run again.
    #[test]
    fn a_slow_series_of_replays_does_not_return_a_dead_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let by = Identity::generate();
        let (mut state, who) = quiet_since_100_secs_of(by.author_key());
        state
            .peer_stamp
            .insert(by.author_key(), UnixSecs::now() + Duration::from_hours(1));
        for index in 0..STEP_BACK_FRAMES + 3 {
            let stamp = UnixSecs::now() + Duration::from_secs(u64::from(index) * 30);
            let update = compute_observed(&live_frame(&who, &by, stamp), &mut state);
            assert!(
                update.stale() && !update.returned(),
                "replay {index} of a slow series returned the peer"
            );
            if let Some(run) = state.clock_evidence.step_back.get_mut(&by.author_key()) {
                // The next replay comes 5 min later on our clock.
                run.at = run
                    .at
                    .checked_sub(Duration::from_mins(5))
                    .expect("the monotonic clock has run past 5 min since boot");
            }
        }
    }

    /// A key that said goodbye never returns through a run of rising frames.
    #[test]
    fn a_goodbye_is_not_undone_by_a_run_of_rising_frames() {
        let _guard = ::habilis_network_test_tracing::init();
        let by = Identity::generate();
        let (mut state, who) = quiet_since_100_secs_of(by.author_key());
        state.note_left(by.author_key());
        state
            .peer_stamp
            .insert(by.author_key(), UnixSecs::now() + Duration::from_hours(1));
        for index in 0..STEP_BACK_FRAMES + 2 {
            let stamp = UnixSecs::now() + Duration::from_secs(u64::from(index) * 20);
            let update = compute_observed(&live_frame(&who, &by, stamp), &mut state);
            assert!(
                update.stale() && !update.returned(),
                "frame {index} of a key that said goodbye returned the peer"
            );
            if let Some(run) = state.clock_evidence.step_back.get_mut(&by.author_key()) {
                run.at = back_20_secs(run.at);
            }
        }
    }

    /// A goodbye is final for the key that said it, whatever the kind of the frame and whatever its
    /// timestamp says: a copy that was in flight when the peer left, or a replay, adds nothing.
    #[test]
    fn a_frame_of_a_key_that_said_goodbye_is_stale() {
        let _guard = ::habilis_network_test_tracing::init();
        let mesh = MeshId::from("test");
        let who = nick("swift-cedar");
        let leaver = Identity::generate();
        let at = UnixSecs::from(1_000);
        let mut state = fresh_state();
        state.note_left(leaver.author_key());

        let mut frames = Vec::new();
        for kind in [
            MessageKind::Presence {
                subtype: PresenceSubtype::Joined,
            },
            MessageKind::PeerInfo,
            MessageKind::app_broadcast("app_msg"),
            MessageKind::Presence {
                subtype: PresenceSubtype::Alive,
            },
        ] {
            for stamp in [UnixSecs::from(990), at, UnixSecs::from(1_001)] {
                let mut message = Message::new_frame(&mesh, &who, kind.clone(), "".into());
                message.timestamp = stamp;
                frames.push((kind.clone(), stamp, message.sign(&leaver)));
            }
        }
        for (kind, stamp, frame) in frames {
            let update = compute_for(&frame, &state);
            assert!(
                update.stale() && !update.enters_roster(),
                "{kind:?} stamped {stamp} of a key that said goodbye"
            );
        }
    }

    /// The goodbye of one key does not touch another key. A new run takes the nickname in the very
    /// second of the goodbye of the old run, and it is a real arrival.
    #[test]
    fn another_key_is_not_stale_after_a_goodbye() {
        let _guard = ::habilis_network_test_tracing::init();
        let mesh = MeshId::from("test");
        let who = nick("swift-cedar");
        let at = UnixSecs::now();
        let mut state = fresh_state();
        state.note_left(Identity::generate().author_key());

        let mut joined = Message::new_joined(&mesh, &who);
        joined.timestamp = at;
        let update = compute_for(&joined.sign(&Identity::generate()), &state);
        assert!(
            !update.stale() && update.enters_roster(),
            "a new key in the second of an old goodbye is an arrival: {update:?}"
        );
    }

    /// A second goodbye of one key (a copy that a peer still held) changes nothing: the key stays
    /// gone, and the first goodbye is the only one that the nickname loses its entry for.
    #[test]
    fn a_second_goodbye_of_one_key_is_stale() {
        let _guard = ::habilis_network_test_tracing::init();
        let mesh = MeshId::from("test");
        let who = nick("swift-cedar");
        let leaver = Identity::generate();
        let mut state = fresh_state();
        let left = Message::new_left(&mesh, &who).sign(&leaver);
        assert!(
            !compute_for(&left, &state).stale(),
            "the first goodbye of a key is not stale"
        );
        state.note_left(leaver.author_key());
        assert!(
            compute_for(&left, &state).stale(),
            "a copy of the goodbye is stale"
        );
    }

    /// A key is minted per run, so once it has said goodbye nothing it signs is a presence, even
    /// when the timestamp lies after the goodbye. The nickname stays free for another key.
    #[test]
    fn a_key_that_said_goodbye_stays_gone_at_any_timestamp() {
        let _guard = ::habilis_network_test_tracing::init();
        let mesh = MeshId::from("test");
        let who = nick("swift-cedar");
        let leaver = Identity::generate();
        let mut state = fresh_state();
        state.note_left(leaver.author_key());

        let replay = Message::new_joined(&mesh, &who).sign(&leaver);
        let update = compute_for(&replay, &state);
        assert!(
            update.stale() && !update.enters_roster(),
            "a replay of the leaver"
        );

        let newcomer = Message::new_joined(&mesh, &who).sign(&Identity::generate());
        let arrival = compute_for(&newcomer, &state);
        assert!(
            !arrival.stale() && arrival.enters_roster(),
            "another key takes the nickname"
        );
    }
}

#[cfg(kani)]
mod proofs;
