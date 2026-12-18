//! Agreeing who is playing, before anyone starts.
//!
//! A rollback session needs the player list fixed up front and **identical
//! on every peer**, because handles are positional — if two peers order the
//! roster differently they file each other's inputs against the wrong
//! player, which is a desync with no symptom until the game diverges.
//!
//! The engine has no barrier primitive to build that on (checked: `ready`
//! and `NodeEvent::Ready` are local daemon readiness, unrelated to peers),
//! so this is it. It is deliberately small, because it is not a consensus
//! problem: somebody presses start.
//!
//! 1. Every peer periodically broadcasts [`LobbyMessage::Present`].
//! 2. One peer broadcasts [`LobbyMessage::Start`] with the player list.
//! 3. Everyone in that list — including the proposer — builds a session with
//!    handles assigned by position in the list, which is sorted by public
//!    key so it is the same everywhere.
//!
//! Proposals are ranked by `(epoch, then lower session id)`. The epoch
//! counts matches, so a rematch retires the one before it and a straggler
//! from that older match can never resurrect it. The id breaks a tie
//! between two peers pressing start at once, without a round trip: every
//! peer applies the same rule to the same pair of proposals, so they
//! converge on the same one.
//!
//! What this does *not* do is agree on a moment in time — there is no shared
//! wall clock on a habilis-network mesh to agree with. It agrees on *who* and on a
//! logical frame 0; the session's own handshake
//! ([`SessionState::Synchronizing`](crate::SessionState)) aligns the rest.

use std::collections::BTreeMap;

use habilis_network::protocol::js_number::JsUint;
use habilis_network::protocol::{AuthorKey, Nickname};
use serde::{Deserialize, Serialize};

use crate::player_handle::PlayerHandle;

use std::{error, fmt};
/// Which match this is, counting from 1; `0` before the first.
///
/// Monotonic, so a rematch always supersedes the match before it and a
/// straggler from that older match never resurrects it.
///
/// # Examples
///
/// An epoch counts matches, and the next epoch is one more than the last.
///
/// ```
/// use habilis_network_netplay::Epoch;
///
/// assert_eq!(Epoch::ZERO.next().get(), 1);
/// assert_eq!(Epoch::new(4).get(), 4);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Epoch(JsUint);

impl Epoch {
    /// Before the first match.
    pub const ZERO: Self = Self(JsUint::ZERO);

    /// The match with number `number`, or the last match when `number` is above
    /// [`JsUint::MAX`]: an epoch is a JSON integer on the wire, and a `JavaScript` number holds no more.
    #[must_use]
    pub fn new(number: u64) -> Self {
        Self(JsUint::saturating(number))
    }

    /// The match number.
    #[must_use]
    pub fn get(self) -> u64 {
        self.0.get()
    }

    /// The match after this one. The last match, [`JsUint::MAX`], is followed by itself, so a proposal of
    /// it does not outrank the match that holds it and the lobby stops there.
    #[must_use]
    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for Epoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The id of one proposal for a match: the tie-breaker between two proposals
/// for the same [`Epoch`], where the lower one wins, and the scope of one
/// match's packets.
///
/// # Examples
///
/// A session id keeps the number it was made with.
///
/// ```
/// use habilis_network_netplay::SessionId;
///
/// assert_eq!(SessionId::new(9).get(), 9);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(JsUint);

impl SessionId {
    /// The id of `value`, kept to its low 53 bits: an id is a JSON integer on the wire, and a `JavaScript` number holds no more.
    #[must_use]
    pub fn new(value: u64) -> Self {
        Self(JsUint::masked(value))
    }

    /// The id as a number.
    #[must_use]
    pub fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// A point in time, in the caller's own tick unit. The lobby reads no clock:
/// the caller says what "now" is each time it hands a packet in.
///
/// # Examples
///
/// A tick is a point on the lobby clock, and the span since an earlier tick is their difference.
///
/// ```
/// use habilis_network_netplay::{Tick, TickSpan};
///
/// assert_eq!(Tick::new(10).since(Tick::new(4)), TickSpan::new(6));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(u64);

impl Tick {
    /// The tick with number `number`.
    #[must_use]
    pub fn new(number: u64) -> Self {
        Self(number)
    }

    /// How long ago `earlier` was, `0` when it is not earlier.
    #[must_use]
    pub fn since(self, earlier: Self) -> TickSpan {
        TickSpan(self.0.saturating_sub(earlier.0))
    }
}

/// A length of time, in the same tick unit as [`Tick`].
///
/// # Examples
///
/// A span of ticks is the distance between two points on the lobby clock.
///
/// ```
/// use habilis_network_netplay::{Tick, TickSpan};
///
/// assert_eq!(TickSpan::new(6), Tick::new(10).since(Tick::new(4)));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TickSpan(u64);

impl TickSpan {
    /// A span of `ticks` ticks.
    #[must_use]
    pub fn new(ticks: u64) -> Self {
        Self(ticks)
    }
}

/// A lobby packet.
///
/// # Examples
///
/// A lobby announces the presence of its member with a presence message. `LobbyMessage` is in the private lobby module, so this is not compiled.
///
/// ```ignore
/// use habilis_network_netplay::LobbyMessage;
///
/// use habilis_network::protocol::Nickname;
/// use habilis_network_netplay::Lobby;
/// use habilis_network::protocol::identity::Identity;
///
/// let key = Identity::generate().author_key();
/// let nick = Nickname::try_new("alice").expect("a nickname");
/// let mut lobby = Lobby::new(key, nick);
///
/// let message = lobby.presence();
/// assert!(matches!(message, LobbyMessage::Present { .. }));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LobbyMessage {
    /// "I am here, and this is what to call me."
    Present {
        /// The sender's display name. Cosmetic: two players can share one,
        /// because a packet is addressed by public key.
        nick: Nickname,
    },
    /// "Start now, with exactly these players."
    Start {
        /// Which match this is, counting from 1.
        epoch: Epoch,
        /// Tie-breaker between two proposals for the *same* epoch; lower
        /// wins.
        session_id: SessionId,
        /// Every player's public key, sorted. Position is the handle. On
        /// the wire a key is its lowercase hex text.
        #[serde(with = "key_list")]
        players: Vec<AuthorKey>,
    },
}

/// A list of keys as a JSON array of their hex text, the form the lobby has
/// always written. A text that is not a lowercase 64-character hex key
/// refuses the whole message.
mod key_list {
    use habilis_network::protocol::AuthorKey;
    use serde::de::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        keys: &[AuthorKey],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(keys.iter().map(ToString::to_string))
    }

    pub(super) fn deserialize<'de, Decoder: Deserializer<'de>>(
        deserializer: Decoder,
    ) -> Result<Vec<AuthorKey>, Decoder::Error> {
        let texts: Vec<String> = Vec::deserialize(deserializer)?;
        texts
            .iter()
            .map(|text| {
                AuthorKey::decode_hex(text).ok_or_else(|| {
                    Decoder::Error::custom(format!("{text:?} is not a lowercase hex key"))
                })
            })
            .collect()
    }
}

/// Why a match could not be started.
///
/// # Examples
///
/// A match cannot be proposed while the lobby holds one player.
///
/// ```
/// use habilis_network_netplay::{LobbyError};
///
/// use habilis_network::protocol::Nickname;
/// use habilis_network_netplay::Lobby;
/// use habilis_network::protocol::identity::Identity;
///
/// let key = Identity::generate().author_key();
/// let nick = Nickname::try_new("alice").expect("a nickname");
/// let mut lobby = Lobby::new(key, nick);
///
/// let error = lobby.propose().unwrap_err();
/// assert!(matches!(error, LobbyError::NotEnoughPlayers));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum LobbyError {
    /// Fewer than two players are present.
    NotEnoughPlayers,
}

impl fmt::Display for LobbyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotEnoughPlayers => write!(formatter, "need at least two players to start"),
        }
    }
}

impl error::Error for LobbyError {}

/// The agreed shape of a match.
///
/// # Examples
///
/// No match has started until the members agree on one.
///
/// ```
/// use habilis_network::protocol::Nickname;
/// use habilis_network_netplay::Lobby;
/// use habilis_network::protocol::identity::Identity;
///
/// let key = Identity::generate().author_key();
/// let nick = Nickname::try_new("alice").expect("a nickname");
/// let mut lobby = Lobby::new(key, nick);
///
/// assert!(lobby.started().is_none());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StartedMatch {
    /// Which match this is, counting from 1. Every peer agrees on it, so
    /// it doubles as a match number to show a player.
    pub epoch: Epoch,
    /// Distinguishes this match's packets from a previous one's.
    pub session_id: SessionId,
    /// Public keys in handle order. Identical on every peer.
    pub players: Vec<AuthorKey>,
    /// This peer's own handle.
    pub local_handle: PlayerHandle,
}

/// How many matches past the one held a proposal from outside the roster may name. A peer that was away
/// for a few matches sees the lobby's epoch a few rematches on of the one it holds, so a small step must pass. Whoever
/// sends it, a proposal that names a far epoch would otherwise be adopted and set the epoch for every peer that hears it (a
/// proposal of the last epoch, with a session id of 0, outranks every rematch that follows), and a start that makes its sender a
/// player must not make the sender able to name one: no proposal grants that right. The limit that follows: a peer is started only by a proposal within a step of what it holds, so a newcomer that holds no match
/// joins a lobby whose epoch is at most this step, or after the lobby restarts. A newcomer to a lobby that is further on is not started, and nothing in
/// this layer can tell it the epoch with an authority: that would take a signed roster. There is a third way in, which is slow: a newcomer that proposes again and again
/// walks its own epoch up by one for each proposal, and is started when its epoch reaches what the others hold; it takes about as many proposals as the lobby has epochs.
const MAX_EPOCH_STEP: u64 = 8;

/// A match as it is proposed: the epoch, the tie-breaker and the roster.
#[derive(Debug, Clone, Copy)]
struct Proposal<'players, Key> {
    epoch: Epoch,
    session_id: SessionId,
    players: &'players [Key],
}

impl<Key: Ord> Proposal<'_, Key> {
    /// This proposal's position in the roster of `me`, when `me` takes it up over the `held` one.
    ///
    /// A proposal is taken up when it is a real match (counted from epoch 1, with a roster of at
    /// least two keys, sorted and with no key twice, because the position is the handle), `me` is
    /// in it, it names no epoch more than [`MAX_EPOCH_STEP`] past the held one, and it outranks the held one. The rank is
    /// the epoch, and between proposals of one epoch the lower session id, and between those of one session id the lower roster, so
    /// the rank is a total order. Proposals that name epochs within a step of each other settle on the same one in whatever
    /// order they arrive; two that are further apart settle by the order, because the bound is measured from what the peer holds.
    fn accepted_by(&self, me: &Key, held: Option<&Self>) -> Option<usize> {
        let canonical = self.players.windows(2).all(|pair| pair[0] < pair[1]);
        if self.epoch == Epoch::ZERO || self.players.len() < 2 || !canonical {
            return None;
        }
        let handle = self.players.iter().position(|key| key == me)?;
        let held_epoch = held.map_or(Epoch::ZERO, |current| current.epoch);
        if self.epoch.get() > held_epoch.get().saturating_add(MAX_EPOCH_STEP) {
            return None;
        }
        match held {
            Some(current) if !self.outranks(current) => None,
            Some(_) | None => Some(handle),
        }
    }

    /// Whether this proposal retires `other`.
    fn outranks(&self, other: &Self) -> bool {
        self.epoch > other.epoch
            || (self.epoch == other.epoch
                && (self.session_id, self.players) < (other.session_id, other.players))
    }
}

/// One peer we have heard from.
#[derive(Debug, Clone)]
struct Presence {
    nick: Nickname,
    /// When we last heard from them.
    last_seen: Tick,
}

/// Tracks who is present and whether a match has started.
///
/// # Examples
///
/// A lobby tracks the members it has seen and the match, once one starts.
///
/// ```
/// use habilis_network::protocol::Nickname;
/// use habilis_network_netplay::Lobby;
/// use habilis_network::protocol::identity::Identity;
///
/// let key = Identity::generate().author_key();
/// let nick = Nickname::try_new("alice").expect("a nickname");
/// let mut lobby = Lobby::new(key, nick);
///
/// assert_eq!(lobby.present().count(), 1);
/// assert!(lobby.started().is_none());
/// ```
#[derive(Debug, Clone)]
pub struct Lobby {
    my_pubkey: AuthorKey,
    my_nick: Nickname,
    /// Public key -> presence, in sorted order so the roster is canonical.
    present: BTreeMap<AuthorKey, Presence>,
    started: Option<StartedMatch>,
    /// The highest epoch adopted so far; [`Epoch::ZERO`] before the first match.
    epoch: Epoch,
}

impl Lobby {
    /// A lobby for this peer. `my_pubkey` is the signed identity from
    /// `HandlerCtx::our_pubkey`.
    #[must_use]
    pub fn new(my_pubkey: AuthorKey, my_nick: Nickname) -> Self {
        let mut present = BTreeMap::new();
        present.insert(
            my_pubkey,
            Presence {
                nick: my_nick.clone(),
                last_seen: Tick::new(0),
            },
        );
        Self {
            my_pubkey,
            my_nick,
            present,
            started: None,
            epoch: Epoch::ZERO,
        }
    }

    /// The packet to broadcast periodically while waiting.
    #[must_use]
    pub fn presence(&self) -> LobbyMessage {
        LobbyMessage::Present {
            nick: self.my_nick.clone(),
        }
    }

    /// Everyone currently present, as `(public key, nickname)`, in handle
    /// order.
    pub fn present(&self) -> impl Iterator<Item = (AuthorKey, Nickname)> + '_ {
        self.present
            .iter()
            .map(|(pubkey, seen)| (*pubkey, seen.nick.clone()))
    }

    /// Drop peers we have not heard from within `ttl` of `now`.
    ///
    /// Without this the roster only ever grows, and a peer that restarts
    /// is not the peer that left: every launch mints a fresh public key,
    /// so the departed one lingers forever. The next proposal then builds
    /// a match that includes a player who cannot answer, and the session
    /// waits in `Synchronizing` for them — so restarting one side, the
    /// obvious thing to try when a match will not start, wedges the pair
    /// instead of fixing it.
    ///
    /// Never drops us: we are present by definition, and we do not send
    /// ourselves presence to refresh the stamp with.
    ///
    /// A match already agreed is untouched. Its roster was fixed when it
    /// started ([`StartedMatch::players`]) precisely so it cannot shift
    /// under a running session; this only governs who the *next* proposal
    /// will include.
    pub fn expire(&mut self, now: Tick, ttl: TickSpan) {
        let mine = self.my_pubkey;
        self.present
            .retain(|pubkey, seen| *pubkey == mine || now.since(seen.last_seen) <= ttl);
    }

    /// The agreed match, once one has started.
    #[must_use]
    pub fn started(&self) -> Option<&StartedMatch> {
        self.started.as_ref()
    }

    /// The current match as a packet to re-announce, if there is one.
    ///
    /// Broadcast this on the same cadence as [`Self::presence`]. Sending
    /// `LobbyMessage::Start` once is not enough: it crosses the same
    /// fire-and-forget path as everything else here, and a peer that
    /// misses the single copy waits forever for a match the others are
    /// already playing — with no symptom beyond a lobby that never starts.
    ///
    /// Repeating it is free. [`Self::on_message`] ignores any proposal
    /// that does not outrank what the receiver already holds, so a peer
    /// re-announcing a match it merely adopted just helps it spread.
    #[must_use]
    pub fn announcement(&self) -> Option<LobbyMessage> {
        self.started.as_ref().map(|current| LobbyMessage::Start {
            epoch: current.epoch,
            session_id: current.session_id,
            players: current.players.clone(),
        })
    }

    /// Fold in a packet from `pubkey`, seen at `now` (see [`Self::expire`],
    /// which measures staleness against it).
    ///
    /// A proposal that leaves this peer out is somebody else's match: it is ignored, and this peer
    /// stays in the lobby with the match it held (if any). A proposal that names an epoch more than `MAX_EPOCH_STEP` (eight) past
    /// the held one is ignored, whoever sends it. A peer that holds no match counts from epoch zero, so a lobby that is
    /// past `MAX_EPOCH_STEP` does not start it.
    ///
    /// Unparseable packets are ignored rather than reported: a peer running
    /// a different version is not something this peer can act on.
    pub fn on_message(&mut self, pubkey: &AuthorKey, raw: &str, now: Tick) {
        let Ok(message): Result<LobbyMessage, serde_json::Error> = serde_json::from_str(raw) else {
            return;
        };
        match message {
            LobbyMessage::Present { nick } => {
                self.present.insert(
                    *pubkey,
                    Presence {
                        nick,
                        last_seen: now,
                    },
                );
            }
            LobbyMessage::Start {
                epoch,
                session_id,
                players,
            } => {
                self.adopt(epoch, session_id, players);
            }
        }
    }

    /// Accept a proposal, unless an existing one already outranks it.
    ///
    /// Rank is `(epoch, then lower session id, then lower roster)`. The epoch half retires
    /// the previous match outright, so a rematch is adopted even though
    /// its id may be higher; the id half breaks a tie between two peers
    /// proposing the same epoch at once, and the roster breaks a tie of ids, which a sender chooses. Every
    /// peer applies the rules to the same proposals, so they converge without a round trip.
    fn adopt(&mut self, epoch: Epoch, session_id: SessionId, players: Vec<AuthorKey>) {
        let held = self.started.as_ref().map(|current| Proposal {
            epoch: current.epoch,
            session_id: current.session_id,
            players: &current.players,
        });
        let proposal = Proposal {
            epoch,
            session_id,
            players: &players,
        };
        let Some(local_handle) = proposal.accepted_by(&self.my_pubkey, held.as_ref()) else {
            return;
        };
        let local_handle = PlayerHandle::new(local_handle);
        // A replacement at the *same* epoch is the tie-break resolving a
        // proposal race, and it is the one transition a consumer can miss:
        // it changes the agreed session id without changing the epoch, so a
        // consumer that only re-arms on a new epoch keeps the old match.
        let replaced = self
            .started
            .as_ref()
            .is_some_and(|current| current.epoch == epoch);
        tracing::debug!(
            epoch = epoch.get(),
            session_id = session_id.get(),
            local_handle = local_handle.index(),
            players = players.len(),
            replaced,
            "adopted a match"
        );
        self.epoch = epoch;
        self.started = Some(StartedMatch {
            epoch,
            session_id,
            players,
            local_handle,
        });
    }

    /// Propose the *next* match with everyone currently present.
    ///
    /// Returns the packet to broadcast. The proposer has already joined its
    /// own match by the time this returns — [`Self::started`] is populated —
    /// so there is no need to feed the packet back in.
    ///
    /// Calling this again proposes a further match, superseding the current
    /// one. That is how a rematch is started; there is no separate call,
    /// and nothing stops a peer proposing one mid-match, which is the same
    /// thing as abandoning it.
    ///
    /// # Errors
    /// [`LobbyError::NotEnoughPlayers`] below two players.
    pub fn propose(&mut self) -> Result<LobbyMessage, LobbyError> {
        if self.present.len() < 2 {
            return Err(LobbyError::NotEnoughPlayers);
        }
        // `BTreeMap` iterates sorted, so every peer proposing the same set
        // produces the same order and therefore the same handles.
        let players: Vec<AuthorKey> = self.present.keys().copied().collect();
        let epoch = self.epoch.next();
        let session_id = session_id_for(&players, &self.my_pubkey, epoch);
        self.adopt(epoch, session_id, players.clone());
        Ok(LobbyMessage::Start {
            epoch,
            session_id,
            players,
        })
    }
}

/// A match id that is a pure function of the roster, the proposer and the
/// epoch.
///
/// The three inputs each rule out a collision that would matter: the epoch
/// so a rematch is never confused with the match before it, the roster so
/// two different player sets are never confused, and the proposer so two
/// peers proposing the same epoch and roster at once still produce
/// different ids for the tie-break to order.
///
/// Hand-rolled FNV-1a rather than `std`'s hasher, which is randomly seeded
/// per process and would give every peer a different answer — the same
/// portability constraint the determinism contract puts on consumers.
pub(crate) fn session_id_for(
    players: &[AuthorKey],
    proposer: &AuthorKey,
    epoch: Epoch,
) -> SessionId {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    // The hex text of each key, not its raw bytes: the id is a wire value.
    for player in players {
        eat(&player.hex());
        eat(b":");
    }
    eat(b"@");
    eat(&proposer.hex());
    eat(b"#");
    eat(&epoch.get().to_le_bytes());
    SessionId::new(hash)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod fuzz {
    use std::path::Path;
    use std::{fs, str};

    use habilis_network::protocol::{AuthorKey, Nickname};

    use super::{Lobby, LobbyMessage, Tick, TickSpan};

    /// What the lobby must hold for any bytes: each line that parses as a lobby message writes and reads back as itself, and a lobby that gets
    /// the lines in order from two senders, a member and a stranger, whatever they say, never panics, never lets its epoch go back, and expires.
    fn check_lobby_messages(bytes: &[u8]) {
        let member = AuthorKey::from([0xaa; 32]);
        let stranger = AuthorKey::from([0xbb; 32]);
        let mut lobby = Lobby::new(
            member,
            Nickname::try_new("alice").expect("a valid nickname"),
        );
        let mut epoch = lobby.epoch;
        let lines = bytes.split(|byte| *byte == b'\n');
        for (at, line) in lines.enumerate() {
            let read: Result<LobbyMessage, serde_json::Error> = serde_json::from_slice(line);
            if let Ok(message) = read {
                let written =
                    serde_json::to_string(&message).expect("a message that was read serializes");
                let again: Result<LobbyMessage, serde_json::Error> = serde_json::from_str(&written);
                assert_eq!(
                    again.ok(),
                    Some(message),
                    "a lobby message reads back as itself"
                );
            }
            let Ok(raw) = str::from_utf8(line) else {
                continue;
            };
            let sender = if at % 2 == 0 { stranger } else { member };
            lobby.on_message(&sender, raw, Tick::new(u64::try_from(at).unwrap_or(0)));
            lobby.expire(Tick::new(u64::try_from(at).unwrap_or(0)), TickSpan::new(3));
            let now = lobby.epoch;
            assert!(
                now >= epoch,
                "the epoch of the lobby went back: {epoch:?} to {now:?}"
            );
            epoch = now;
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn lobby_messages_hold_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_lobby_messages(bytes));
    }

    /// The golden vectors are the seeds: each lobby fixture goes through the property, and both as one sequence.
    #[test]
    fn lobby_messages_hold_for_the_golden_vectors() {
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
            if !name.starts_with("lobby-") {
                continue;
            }
            let text = fs::read(&path).expect("a fixture reads");
            check_lobby_messages(&text);
            all.extend_from_slice(&text);
            seen += 1;
        }
        check_lobby_messages(&all);
        assert_eq!(seen, 2, "the two lobby fixtures were found");
    }
}

#[cfg(test)]
mod tests {
    use super::{Epoch, Lobby, LobbyError, LobbyMessage, PlayerHandle, SessionId, Tick, TickSpan};
    use habilis_network::protocol::{AuthorKey, Nickname, js_number};

    fn key(byte: u8) -> AuthorKey {
        AuthorKey::from([byte; 32])
    }

    fn nick(text: &str) -> Nickname {
        Nickname::try_new(text).expect("a valid nickname")
    }

    fn raw(message: &LobbyMessage) -> String {
        serde_json::to_string(message).expect("a lobby message serializes")
    }

    /// The roster order is the handle order, and it was the order of the hex
    /// text. Byte order of a key is the same order, so no handle moves.
    #[test]
    fn the_order_of_the_keys_is_the_order_of_their_hex_text() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut keys = [0xff, 0x0a, 0xa0, 0x9f, 0x10].map(key);
        keys.sort();
        let by_text = {
            let mut texts: Vec<String> = keys.iter().map(ToString::to_string).collect();
            texts.sort();
            texts
        };
        let sorted_text: Vec<String> = keys.iter().map(ToString::to_string).collect();
        assert_eq!(
            sorted_text, by_text,
            "the key order is the order of their hex text"
        );
    }

    #[test]
    fn a_start_with_a_key_that_is_not_lowercase_hex_is_ignored() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        let upper = "AA".repeat(32);
        let raw = format!(
            r#"{{"Start":{{"epoch":1,"session_id":1,"players":["{upper}","{}"]}}}}"#,
            key(0xbb)
        );
        lobby.on_message(&key(0xbb), &raw, Tick::new(0));
        assert!(
            lobby.started().is_none(),
            "a start with a key that is not lowercase hex is ignored"
        );
    }

    /// A nickname that `Nickname::try_new` refuses is not a presence.
    #[test]
    fn a_presence_with_a_nickname_the_wire_refuses_is_dropped() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        lobby.on_message(&key(0xbb), r#"{"Present":{"nick":""}}"#, Tick::new(0));
        let present: Vec<_> = lobby.present().collect();
        assert_eq!(
            present,
            vec![(key(0xaa), nick("alice"))],
            "a presence with a nickname the wire refuses is dropped"
        );
    }

    #[test]
    fn a_peer_is_present_in_its_own_lobby() {
        let _guard = ::habilis_network_test_tracing::init();
        let lobby = Lobby::new(key(0xaa), nick("alice"));
        let present: Vec<_> = lobby.present().collect();
        assert_eq!(
            present,
            vec![(key(0xaa), nick("alice"))],
            "a peer is present in its own lobby"
        );
    }

    #[test]
    fn presence_from_a_peer_is_recorded() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        lobby.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(0),
        );
        assert_eq!(
            lobby.present().count(),
            2,
            "a presence from a peer is recorded"
        );
    }

    #[test]
    fn starting_alone_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        assert_eq!(
            lobby.propose(),
            Err(LobbyError::NotEnoughPlayers),
            "starting alone is refused with not enough players"
        );
    }

    /// A nickname is a label, so two keys can use one. The lobby keys its players by public key and
    /// the engine addresses a packet by key, so both players start the match.
    #[test]
    fn two_peers_sharing_a_nickname_start_a_match_with_both_keys() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        lobby.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present {
                nick: nick("alice"),
            }),
            Tick::new(0),
        );
        let Ok(LobbyMessage::Start { players, .. }) = lobby.propose() else {
            panic!("two keys that share a nickname could not start a match");
        };
        assert_eq!(
            players,
            vec![key(0xaa), key(0xbb)],
            "the match holds both keys, in key order"
        );
    }

    /// The property the whole module exists for.
    #[test]
    fn both_peers_derive_the_same_handles() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut alice = Lobby::new(key(0xaa), nick("alice"));
        let mut bob = Lobby::new(key(0xbb), nick("bob"));
        alice.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(0),
        );
        bob.on_message(
            &key(0xaa),
            &raw(&LobbyMessage::Present {
                nick: nick("alice"),
            }),
            Tick::new(0),
        );

        let start = alice.propose().expect("two distinct players");
        bob.on_message(&key(0xaa), &raw(&start), Tick::new(0));

        let alice_match = alice.started().expect("proposer joins its own match");
        let bob_match = bob.started().expect("bob adopted it");
        assert_eq!(
            alice_match.players, bob_match.players,
            "both peers derive the same players"
        );
        assert_eq!(
            alice_match.session_id, bob_match.session_id,
            "both peers derive the same session id"
        );
        assert_eq!(
            alice_match.local_handle,
            PlayerHandle::new(0),
            "aaa sorts first"
        );
        assert_eq!(
            bob_match.local_handle,
            PlayerHandle::new(1),
            "bob's local handle is player one"
        );
    }

    #[test]
    fn simultaneous_proposals_converge_on_the_lower_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut alice = Lobby::new(key(0xaa), nick("alice"));
        let mut bob = Lobby::new(key(0xbb), nick("bob"));
        alice.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(0),
        );
        bob.on_message(
            &key(0xaa),
            &raw(&LobbyMessage::Present {
                nick: nick("alice"),
            }),
            Tick::new(0),
        );

        // Both press start before hearing the other.
        let from_alice = alice.propose().expect("valid");
        let from_bob = bob.propose().expect("valid");
        alice.on_message(&key(0xbb), &raw(&from_bob), Tick::new(0));
        bob.on_message(&key(0xaa), &raw(&from_alice), Tick::new(0));

        let alice_match = alice.started().expect("started");
        let bob_match = bob.started().expect("started");
        assert_eq!(
            alice_match.session_id, bob_match.session_id,
            "both must land on the same match, or they play different games"
        );
        assert_eq!(
            alice_match.players, bob_match.players,
            "simultaneous proposals converge on the same players"
        );
    }

    /// The single `Start` packet crosses a lossy path, so the lobby has to
    /// be able to say it again.
    #[test]
    fn a_started_match_can_be_announced_again_and_a_peer_that_missed_it_catches_up() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut alice = Lobby::new(key(0xaa), nick("alice"));
        let mut bob = Lobby::new(key(0xbb), nick("bob"));
        alice.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(0),
        );
        bob.on_message(
            &key(0xaa),
            &raw(&LobbyMessage::Present {
                nick: nick("alice"),
            }),
            Tick::new(0),
        );

        // Alice starts, and the packet is dropped on the way to Bob.
        alice.propose().expect("two distinct players");
        assert!(
            bob.started().is_none(),
            "bob has no match before the announcement"
        );

        let again = alice.announcement().expect("alice is in a match");
        bob.on_message(&key(0xaa), &raw(&again), Tick::new(0));
        assert_eq!(
            bob.started().map(|current| current.session_id),
            alice.started().map(|current| current.session_id),
            "a peer that missed the start catches up on the announcement",
        );
    }

    #[test]
    fn a_lobby_with_no_match_has_nothing_to_announce() {
        let _guard = ::habilis_network_test_tracing::init();
        let lobby = Lobby::new(key(0xaa), nick("alice"));
        assert_eq!(
            lobby.announcement(),
            None,
            "a lobby with no match has nothing to announce"
        );
    }

    #[test]
    fn a_peer_that_stops_announcing_is_dropped() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        lobby.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(100),
        );
        assert_eq!(
            lobby.present().count(),
            2,
            "a peer that stops announcing is dropped"
        );

        lobby.expire(Tick::new(160), TickSpan::new(50));
        let present: Vec<_> = lobby.present().collect();
        assert_eq!(
            present,
            vec![(key(0xaa), nick("alice"))],
            "bob went quiet for longer than the ttl and must not be proposed into a match"
        );
    }

    #[test]
    fn a_peer_that_keeps_announcing_is_kept_and_we_never_expire_ourselves() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        for now in [Tick::new(100), Tick::new(150), Tick::new(200)] {
            lobby.on_message(
                &key(0xbb),
                &raw(&LobbyMessage::Present { nick: nick("bob") }),
                now,
            );
            lobby.expire(now, TickSpan::new(50));
        }
        assert_eq!(
            lobby.present().count(),
            2,
            "a peer that keeps announcing is kept"
        );

        // We never receive our own presence, so our stamp stays at 0 —
        // expiring on that would delete the one peer that is certainly here.
        lobby.expire(Tick::new(10_000), TickSpan::new(50));
        let present: Vec<_> = lobby.present().collect();
        assert_eq!(
            present,
            vec![(key(0xaa), nick("alice"))],
            "the peer that keeps announcing stays present"
        );
    }

    #[test]
    fn expiry_does_not_disturb_a_match_already_agreed() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        lobby.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(10),
        );
        let started = lobby.propose().expect("two distinct players");
        let before = lobby.started().cloned();

        lobby.expire(Tick::new(10_000), TickSpan::new(50));
        assert_eq!(
            lobby.started().cloned(),
            before,
            "a running match's roster is fixed at start; only the next proposal narrows"
        );
        let _ = started;
    }

    #[test]
    fn a_match_between_other_people_is_ignored() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = Lobby::new(key(0xaa), nick("alice"));
        lobby.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Start {
                epoch: Epoch::new(1),
                session_id: SessionId::new(1),
                players: vec![key(0xbb), key(0xcc)],
            }),
            Tick::new(0),
        );
        assert!(
            lobby.started().is_none(),
            "a match between other people is ignored"
        );
    }

    /// Rematch. The point of the epoch: the second match's id may well be
    /// *higher* than the first's, which the tie-break alone would refuse.
    #[test]
    fn a_second_proposal_supersedes_the_first_on_both_peers() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut alice = Lobby::new(key(0xaa), nick("alice"));
        let mut bob = Lobby::new(key(0xbb), nick("bob"));
        alice.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(0),
        );
        bob.on_message(
            &key(0xaa),
            &raw(&LobbyMessage::Present {
                nick: nick("alice"),
            }),
            Tick::new(0),
        );

        let first = alice.propose().expect("two distinct players");
        bob.on_message(&key(0xaa), &raw(&first), Tick::new(0));
        let first_id = alice.started().expect("started").session_id;

        let second = bob.propose().expect("still two players");
        alice.on_message(&key(0xbb), &raw(&second), Tick::new(0));

        for lobby in [&alice, &bob] {
            let current = lobby.started().expect("started");
            assert_eq!(
                current.epoch,
                Epoch::new(2),
                "a second proposal supersedes the first with the newer epoch"
            );
            assert_ne!(
                current.session_id, first_id,
                "a rematch must not reuse the previous match's id, or its \
                 stragglers would pass for live input"
            );
        }
        assert_eq!(
            alice.started().expect("started").session_id,
            bob.started().expect("started").session_id,
            "both peers hold the session of the second proposal"
        );
    }

    #[test]
    fn a_straggler_from_the_previous_match_never_resurrects_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut alice = Lobby::new(key(0xaa), nick("alice"));
        alice.on_message(
            &key(0xbb),
            &raw(&LobbyMessage::Present { nick: nick("bob") }),
            Tick::new(0),
        );
        let stale = alice.propose().expect("two distinct players");
        alice.propose().expect("rematch");
        let current = alice.started().expect("started").clone();

        alice.on_message(&key(0xbb), &raw(&stale), Tick::new(0));
        assert_eq!(
            alice.started(),
            Some(&current),
            "an epoch-1 packet arriving after epoch 2 must be ignored"
        );
    }

    fn start(epoch: u64, session: u64, players: &[u8]) -> String {
        raw(&LobbyMessage::Start {
            epoch: Epoch::new(epoch),
            session_id: SessionId::new(session),
            players: players.iter().copied().map(key).collect(),
        })
    }

    fn lobby_of(me: u8) -> Lobby {
        Lobby::new(key(me), nick("me"))
    }

    #[test]
    fn a_start_with_epoch_zero_is_not_a_match() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = lobby_of(1);

        lobby.on_message(&key(2), &start(0, 5, &[1, 2]), Tick::new(0));

        assert!(lobby.started().is_none(), "matches count from 1");
    }

    #[test]
    fn a_start_with_one_player_is_not_a_match() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = lobby_of(1);

        lobby.on_message(&key(2), &start(1, 5, &[1]), Tick::new(0));

        assert!(lobby.started().is_none(), "a match needs two players");
    }

    #[test]
    fn a_start_with_a_repeated_or_unsorted_roster_is_not_a_match() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut repeated = lobby_of(1);
        let mut unsorted = lobby_of(1);

        repeated.on_message(&key(2), &start(1, 5, &[1, 1]), Tick::new(0));
        unsorted.on_message(&key(2), &start(1, 5, &[2, 1]), Tick::new(0));

        assert!(repeated.started().is_none(), "one key is one player");
        assert!(
            unsorted.started().is_none(),
            "the roster is sorted, because the position is the handle"
        );
    }

    /// Membership cannot be granted by a proposal that the lobby adopts: a key that is not a player sends a start inside the step that names
    /// it a player, and then a start at the last epoch, which would outrank every match that follows and wedge the lobby.
    #[test]
    fn a_start_that_makes_its_sender_a_player_does_not_let_it_name_any_epoch() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = lobby_of(1);

        lobby.on_message(&key(9), &start(1, 0, &[1, 9]), Tick::new(0));
        lobby.on_message(
            &key(9),
            &start(js_number::MAX_SAFE_INTEGER, 0, &[1, 9]),
            Tick::new(0),
        );

        assert_eq!(
            lobby.started().map(|current| current.epoch),
            Some(Epoch::new(1)),
            "the second start is far past the step, whoever sends it"
        );
    }

    /// An epoch above the largest integer that a `JavaScript` number holds is not a value of the wire: the frame is malformed and ignored, as
    /// one that is not JSON, and the last epoch that is one is read.
    #[test]
    fn a_start_with_an_epoch_above_the_bound_is_ignored_and_one_at_the_bound_is_read() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut past = lobby_of(1);
        let mut at = lobby_of(1);
        past.on_message(&key(1), &start(1, 0, &[1, 2]), Tick::new(0));
        at.on_message(&key(1), &start(1, 0, &[1, 2]), Tick::new(0));
        let above = format!(
            r#"{{"Start":{{"epoch":{},"session_id":3,"players":["{}","{}"]}}}}"#,
            js_number::MAX_SAFE_INTEGER + 1,
            "01".repeat(32),
            "02".repeat(32)
        );

        past.on_message(&key(2), &above, Tick::new(0));

        assert_eq!(
            past.started().map(|current| current.epoch),
            Some(Epoch::new(1)),
            "an epoch past the bound does not replace the match"
        );
        let read: Result<LobbyMessage, _> = serde_json::from_str(&above);
        assert!(read.is_err(), "the frame is refused as a whole");
        assert_eq!(
            Epoch::new(u64::MAX),
            Epoch::new(js_number::MAX_SAFE_INTEGER),
            "an epoch made from a larger number is the last one"
        );
        assert_eq!(
            Epoch::new(js_number::MAX_SAFE_INTEGER).next(),
            Epoch::new(js_number::MAX_SAFE_INTEGER),
            "the last epoch is followed by itself, so a proposal of it does not outrank"
        );
        at.on_message(
            &key(2),
            &start(js_number::MAX_SAFE_INTEGER, 3, &[1, 2]),
            Tick::new(0),
        );
        assert_eq!(
            at.started().map(|current| current.epoch.get()),
            Some(1),
            "the last epoch is past the step of a peer at epoch 1, whoever sends it"
        );
    }

    /// The id of a session is a JSON integer, so it is 53 bits: a hash of any width is masked, and the wire refuses a wider number.
    #[test]
    fn a_session_id_is_kept_to_53_bits_and_the_wire_refuses_a_wider_one() {
        let _guard = ::habilis_network_test_tracing::init();

        assert_eq!(
            SessionId::new(u64::MAX).get(),
            js_number::MAX_SAFE_INTEGER,
            "masked"
        );
        assert_eq!(SessionId::new(9).get(), 9, "a small id is itself");
        let hash = super::session_id_for(&[key(1), key(2)], &key(1), Epoch::new(2));
        assert!(
            hash.get() <= js_number::MAX_SAFE_INTEGER,
            "a derived id is within the bound"
        );
        let past: Result<SessionId, _> = serde_json::from_str("9007199254740992");
        assert!(past.is_err(), "the bound plus one is refused");
        let at: Result<SessionId, _> = serde_json::from_str("9007199254740991");
        assert_eq!(
            at.ok(),
            Some(SessionId::new(js_number::MAX_SAFE_INTEGER)),
            "the bound is read"
        );
    }

    #[test]
    fn a_stranger_far_ahead_does_not_wedge_the_lobby() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = lobby_of(1);
        lobby.on_message(
            &key(2),
            &raw(&LobbyMessage::Present { nick: nick("two") }),
            Tick::new(0),
        );

        // Key 9 is no player of a held match, and saying that it is present does not make it one.
        lobby.on_message(
            &key(9),
            &raw(&LobbyMessage::Present { nick: nick("nine") }),
            Tick::new(0),
        );
        lobby.on_message(
            &key(9),
            &start(js_number::MAX_SAFE_INTEGER, 0, &[1, 2]),
            Tick::new(0),
        );
        let proposal = lobby.propose();

        assert!(
            matches!(proposal, Ok(LobbyMessage::Start { epoch, .. }) if epoch == Epoch::new(1)),
            "a stranger's epoch is not the one the next match counts from, got {proposal:?}"
        );
        assert_eq!(
            lobby.started().map(|current| current.epoch),
            Some(Epoch::new(1)),
            "this peer's own proposal is the match it holds"
        );
    }

    /// The limit that the bound has, pinned so that a change of it has to face it: a newcomer that holds no match is started by a proposal
    /// up to `MAX_EPOCH_STEP`, and not by the announcement of a lobby that is at epoch 20.
    #[test]
    fn a_newcomer_is_not_started_by_a_lobby_that_is_past_the_step() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut newcomer = lobby_of(1);

        newcomer.on_message(&key(2), &start(20, 5, &[1, 2]), Tick::new(0));
        newcomer.on_message(&key(2), &start(21, 5, &[1, 2]), Tick::new(0));

        assert!(
            newcomer.started().is_none(),
            "epoch 20 and the rematch at 21 are past the step of a peer that holds nothing"
        );
        newcomer.on_message(
            &key(2),
            &start(super::MAX_EPOCH_STEP, 5, &[1, 2]),
            Tick::new(0),
        );
        assert!(
            newcomer.started().is_some(),
            "a lobby at the step starts it"
        );
    }

    #[test]
    fn a_stranger_a_step_ahead_is_taken_up_and_one_past_the_step_is_not() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut near = lobby_of(1);
        let mut far = lobby_of(1);

        near.on_message(
            &key(9),
            &start(super::MAX_EPOCH_STEP, 5, &[1, 2]),
            Tick::new(0),
        );
        far.on_message(
            &key(9),
            &start(super::MAX_EPOCH_STEP + 1, 5, &[1, 2]),
            Tick::new(0),
        );

        assert!(
            near.started().is_some(),
            "a rematch a few matches on is taken up"
        );
        assert!(far.started().is_none(), "a stranger past the step is not");
    }

    #[test]
    fn two_proposals_with_one_epoch_and_one_session_id_settle_on_one_roster_in_either_order() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mut first, mut second) = (lobby_of(1), lobby_of(1));

        first.on_message(&key(2), &start(1, 7, &[1, 2]), Tick::new(0));
        first.on_message(&key(3), &start(1, 7, &[1, 3]), Tick::new(0));
        second.on_message(&key(3), &start(1, 7, &[1, 3]), Tick::new(0));
        second.on_message(&key(2), &start(1, 7, &[1, 2]), Tick::new(0));

        let first_roster = first.started().map(|current| current.players.clone());
        let second_roster = second.started().map(|current| current.players.clone());
        assert_eq!(
            first_roster, second_roster,
            "the order the proposals arrive in does not decide the roster"
        );
    }

    #[test]
    fn a_match_that_leaves_this_peer_out_is_ignored_and_the_held_match_stays() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut lobby = lobby_of(1);
        lobby.on_message(&key(2), &start(1, 5, &[1, 2]), Tick::new(0));

        lobby.on_message(&key(2), &start(2, 5, &[2, 3]), Tick::new(0));

        assert_eq!(
            lobby
                .started()
                .map(|current| (current.epoch, current.players.clone())),
            Some((Epoch::new(1), vec![key(1), key(2)])),
            "a later match of two other peers does not replace the one this peer plays"
        );
    }
}
