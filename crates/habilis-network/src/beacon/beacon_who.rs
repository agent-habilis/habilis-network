//! The question "who serves this beacon?". Two holders share one endpoint id, so a dial that
//! connects cannot tell them apart. The answer can: it names the member that serves the beacon
//! that was reached, and the beacon itself, since a member can bind more than one in its life.

use std::fmt;
use std::pin::pin;
use std::time::Duration;

use iroh::endpoint::{ConnectError, Connection};
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::time;

use crate::lookup::{self, ProbeAnswer};
use crate::util::tuning::{HEAL_PROBE, HOLDER_ANSWER};

/// ALPN of the question. Wire-load-bearing: both ends must agree, so it moves only with a
/// deliberate protocol break. A longer frame is not such a break: a refusal by ALPN counts toward
/// `RefusedLongEnough`, so a node of an older release would claim a second beacon.
pub(crate) const BEACON_WHO_ALPN: &[u8] = b"habilis-mesh/beacon-who/1";

/// The bytes of the id of the member in the frame.
const MEMBER_BYTES: usize = 32;

/// The bytes of a frame: the id of the member, then the number of the beacon.
pub(super) const FRAME_BYTES: usize = MEMBER_BYTES + size_of::<u64>();

/// The most bytes of a frame that the ask reads. A longer one names nobody and is not read to its end.
const MAX_FRAME_BYTES: usize = FRAME_BYTES + 1;

/// The number of a beacon, drawn when it is bound. Two beacons of one member have the same two ids, and only this
/// number tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BeaconNumber(pub(crate) u64);

/// The `ProtocolHandler` of a beacon: it names the member that serves it, and the beacon.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BeaconWho {
    holder: EndpointId,
    beacon: BeaconNumber,
}

impl BeaconWho {
    /// The handler of a beacon that `holder` binds now.
    pub(crate) fn new(holder: EndpointId) -> Self {
        Self {
            holder,
            beacon: BeaconNumber(rand::random()),
        }
    }
}

impl ProtocolHandler for BeaconWho {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let Ok(mut send) = connection.open_uni().await else {
            return Ok(());
        };
        let written = send.write_all(&frame_of(&self.holder, self.beacon)).await;
        if written.is_ok() && send.finish().is_ok() {
            // The asker closes the connection once it has read the id; a drop here would cut the
            // stream before it is delivered. The wait ends at the budget of a probe.
            let _ = time::timeout(HEAL_PROBE, connection.closed()).await;
        }
        Ok(())
    }
}

/// Why an ask read nothing, or no id. The causes are a closed list: each has one word with no space,
/// which the log line of the holder probe carries and a parser reads. A new cause is a new word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    /// The far side ended the dial: a beacon that closes, or a program that refuses the ALPN.
    DialOrAlpnRefused,
    /// The dial ended on this side, before the time of the ask, and the far side said nothing.
    DialFailed,
    /// No connection came up in the budget.
    NoConnection,
    /// A connection came up and no frame followed in the budget.
    NoFrame,
    /// The frame has another length: a beacon of another version, or no beacon.
    FrameWrongLength,
    /// The frame has the right length, and its first bytes are not an endpoint id.
    FrameNotAnId,
    /// The beacon opened no stream.
    NoStream,
    /// The frame was not read to its end.
    FrameNotRead,
    /// The prober endpoint did not bind.
    ProberNotBound,
    /// The task of the probe ended with no answer.
    ProbeTaskEnded,
    /// A departure cancelled the probe.
    Cancelled,
    /// The ladder has no busy rung to ask.
    NoBusyRung,
    /// A rung answered as the id.
    RungAnsweredAsId,
    /// No rung answered as the id.
    NoRungAnswered,
    /// There is no address to dial and no lookup to resolve the id.
    NothingToDial,
    /// The DHT gave no record of the id with an address in the budget: a joiner cannot find this
    /// holder either.
    NoRecord,
}

impl Cause {
    /// The word of the cause in the log line of the holder probe.
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::DialOrAlpnRefused => "dial_or_alpn_refused",
            Self::DialFailed => "dial_failed",
            Self::NoConnection => "no_connection",
            Self::NoFrame => "no_frame",
            Self::FrameWrongLength => "frame_wrong_length",
            Self::FrameNotAnId => "frame_not_an_id",
            Self::NoStream => "no_stream",
            Self::FrameNotRead => "frame_not_read",
            Self::ProberNotBound => "prober_not_bound",
            Self::ProbeTaskEnded => "probe_task_ended",
            Self::Cancelled => "cancelled",
            Self::NoBusyRung => "no_busy_rung",
            Self::RungAnsweredAsId => "rung_answered_as_id",
            Self::NoRungAnswered => "no_rung_answered",
            Self::NothingToDial => "nothing_to_dial",
            Self::NoRecord => "no_record",
        }
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.word())
    }
}

/// What a dial to the rendezvous id found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WhoAnswer<Peer = EndpointId> {
    /// The beacon that answered is served by the member that asked.
    Ours,
    /// The beacon with this number answered, and another member serves it.
    Rival(Peer, BeaconNumber),
    /// A connection came up and no valid frame followed: someone is there, and it did not say who
    /// (a slow beacon, a frame that is not an id). The cause says why.
    Reached(Cause),
    /// Nothing was reached: no answer in time, or a refusal of the dial or of the ALPN. The cause
    /// says why.
    Unknown(Cause),
    /// The far side said no word, and the prober had no way to a holder, so the ask says nothing about one: it is no
    /// reading.
    NoWay,
}

impl<Peer: Copy> WhoAnswer<Peer> {
    /// Whether the ask ended with no word of the far side. A refusal is a word: it proves a way to the far side.
    pub(crate) fn is_silence(self) -> bool {
        match self {
            Self::Unknown(cause) => cause != Cause::DialOrAlpnRefused,
            Self::NoWay => true,
            Self::Ours | Self::Rival(..) | Self::Reached(_) => false,
        }
    }

    /// The beacon of another member that answered, if the answer names one.
    pub(crate) fn beacon_of_rival(self) -> Option<BeaconNumber> {
        match self {
            Self::Rival(_, beacon) => Some(beacon),
            Self::Ours | Self::Reached(_) | Self::Unknown(_) | Self::NoWay => None,
        }
    }

    /// The member that serves the beacon that answered, if it is another one.
    pub(crate) fn rival(self) -> Option<Peer> {
        match self {
            Self::Rival(member, _) => Some(member),
            Self::Ours | Self::Reached(_) | Self::Unknown(_) | Self::NoWay => None,
        }
    }

    /// The word of the answer in the log line of the holder probe. A parser reads this word, not the
    /// `Debug` text; the words are pinned by a test.
    pub(crate) fn kind(self) -> &'static str {
        match self {
            Self::Ours => "ours",
            Self::Rival(..) => "rival",
            Self::Reached(_) => "reached",
            Self::Unknown(_) => "unknown",
            Self::NoWay => "no_way",
        }
    }

    /// The cause of a `Reached` or `Unknown`, and nothing for the others.
    pub(crate) fn cause(self) -> Option<Cause> {
        match self {
            Self::Reached(cause) | Self::Unknown(cause) => Some(cause),
            Self::Ours | Self::Rival(..) | Self::NoWay => None,
        }
    }
}

/// Ask the beacon at `target` which member serves it. `own` is the member that asks. `budget` is
/// the time of the whole ask ([`budget_ends`]). Each answer that is not `Ours` or `Rival` is logged
/// with its cause, so that the rate of them can be read from a log.
pub(crate) async fn ask_who(
    prober: &Endpoint,
    target: EndpointAddr,
    own: EndpointId,
    budget: Duration,
) -> WhoAnswer {
    let mut end = pin!(budget_ends(lookup::relay_connects(prober), budget));
    let connection = tokio::select! {
        biased;
        dialed = prober.connect(target, BEACON_WHO_ALPN) => match dialed {
            Ok(connection) => connection,
            Err(error) => {
                tracing::debug!(target: "habilis_network::beacon", %error, "ask who: the dial failed");
                return nobody(cause_of_dial_error(&error));
            }
        },
        () = &mut end => return nobody(Cause::NoConnection),
    };
    let frame = tokio::select! {
        biased;
        frame = read_frame(&connection) => frame.map_err(somebody),
        () = &mut end => Err(somebody(Cause::NoFrame)),
    };
    // An orderly close lets the beacon end its wait at once.
    connection.close(0u32.into(), b"who");
    frame.map_or_else(|answer| answer, |frame| answer_of(&frame, own))
}

/// Ends when both times of an ask are over: `budget` from its start, and [`HOLDER_ANSWER`] from the end of
/// `relay_connects`. The dial starts at once, but over a relay it goes out only when the relay is connected. A
/// prober whose relay does not connect in `budget` has no more than that.
pub(super) async fn budget_ends(relay_connects: impl Future<Output = ()>, budget: Duration) {
    let holder_answers = async {
        if time::timeout(budget, relay_connects).await.is_ok() {
            time::sleep(HOLDER_ANSWER.min(budget)).await;
        }
    };
    tokio::join!(time::sleep(budget), holder_answers);
}

/// The answer that a frame gives to the member `own`: the frame is what [`frame_of`] writes, and nothing else.
pub(super) fn answer_of(frame: &[u8], own: EndpointId) -> WhoAnswer {
    let halves: Option<(&[u8; MEMBER_BYTES], &[u8])> = frame.split_first_chunk();
    let Some((member, rest)) = halves else {
        return somebody(Cause::FrameWrongLength);
    };
    let Ok(number) = <[u8; 8]>::try_from(rest) else {
        return somebody(Cause::FrameWrongLength);
    };
    match EndpointId::from_bytes(member) {
        Ok(holder) if holder == own => WhoAnswer::Ours,
        Ok(holder) => WhoAnswer::Rival(holder, BeaconNumber(u64::from_be_bytes(number))),
        Err(_) => somebody(Cause::FrameNotAnId),
    }
}

/// The frame that a beacon sends: the 32 bytes of the id of the member that serves it, then the 8 bytes of its own
/// number, the highest first.
pub(super) fn frame_of(holder: &EndpointId, beacon: BeaconNumber) -> [u8; FRAME_BYTES] {
    let mut frame = [0; FRAME_BYTES];
    let (member, number) = frame.split_at_mut(MEMBER_BYTES);
    member.copy_from_slice(holder.as_bytes());
    number.copy_from_slice(&beacon.0.to_be_bytes());
    frame
}

/// The frame that the beacon on `connection` sends, or why there is none.
async fn read_frame(connection: &Connection) -> Result<Vec<u8>, Cause> {
    let mut recv = connection.accept_uni().await.map_err(|_| Cause::NoStream)?;
    recv.read_to_end(MAX_FRAME_BYTES)
        .await
        .map_err(|_| Cause::FrameNotRead)
}

/// Who ended a dial that gave no connection.
fn cause_of_dial_error(error: &ConnectError) -> Cause {
    match lookup::answer_of_connect_error(error) {
        ProbeAnswer::Ours | ProbeAnswer::Foreign | ProbeAnswer::Refused => Cause::DialOrAlpnRefused,
        ProbeAnswer::NoAnswer => Cause::DialFailed,
    }
}

fn nobody(cause: Cause) -> WhoAnswer {
    tracing::debug!(target: "habilis_network::beacon", %cause, "ask who: nobody reached");
    WhoAnswer::Unknown(cause)
}

fn somebody(cause: Cause) -> WhoAnswer {
    tracing::debug!(target: "habilis_network::beacon", %cause, "ask who: reached, no valid frame");
    WhoAnswer::Reached(cause)
}
