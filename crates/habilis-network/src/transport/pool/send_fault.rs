//! Why a unicast send did not end with the end of the peer.

use std::time::Duration;
use std::{error, fmt};

use super::timeouts::SEND_TIMED_OUT;

/// The cause of a send that the peer did not acknowledge. The phase is the phase of the SENDER: the
/// commit is its finish of the stream. A fault before it is certain: the peer never takes the frame.
/// A fault after it is not: the peer can have taken the frame, and the sender did not hear it.
#[derive(Debug)]
pub(crate) enum SendFault {
    /// The peer said no before it held the frame: its inbox is full, or the frame is too long. The
    /// peer is there, so no second send follows.
    NotTaken,
    /// The connection ended, or its stream failed, before the commit.
    LostBeforeCommit(String),
    /// The wait of the send ended before the commit, after `after`. The text says which step was
    /// waiting.
    TimedOutBeforeCommit { step: &'static str, after: Duration },
    /// The connection ended, or its stream failed, after the commit.
    LostAfterCommit(String),
    /// The wait of the send ended after the commit, after `after`, before the peer ended its side.
    TimedOutAfterCommit(Duration),
}

/// How far a unicast send had got when it failed. The phase is the phase of the SENDER, and the commit, the finish
/// of the stream, is the line between the phases that are certain and the one that is not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SendPhase {
    /// A stream is being opened.
    Opening,
    /// The length and the frame are being written, uncommitted.
    Writing,
    /// The frame is written and the peer is being waited for to hold it.
    AwaitingHeld,
    /// The stream is finished: the peer can have taken the frame, and the sender waits for its end.
    Committed,
}

impl SendPhase {
    /// The step that a wait of this phase was on.
    fn step(self) -> &'static str {
        match self {
            Self::Opening => "no stream was opened",
            Self::Writing => "the peer read nothing",
            Self::AwaitingHeld => "the peer did not hold the frame",
            Self::Committed => "the peer did not end the frame",
        }
    }
}

/// Why a unicast send failed, apart from how far it had got.
#[derive(Debug)]
pub(super) enum SendCause {
    /// The connection ended, or its stream failed, for this reason.
    Lost(String),
    /// A wait of the send ended after this long.
    TimedOut(Duration),
    /// The peer reset the stream to say that it does not take the frame.
    SaidNo,
}

impl SendFault {
    /// The fault of a send that failed for `cause` in `phase`: the only place that tells a fault before the commit
    /// from one after it, so no fault is committed unless the send was.
    pub(super) fn at(phase: SendPhase, cause: SendCause) -> Self {
        match (phase, cause) {
            (_, SendCause::SaidNo) => Self::NotTaken,
            (SendPhase::Committed, SendCause::Lost(why)) => Self::LostAfterCommit(why),
            (_, SendCause::Lost(why)) => Self::LostBeforeCommit(why),
            (SendPhase::Committed, SendCause::TimedOut(after)) => Self::TimedOutAfterCommit(after),
            (_, SendCause::TimedOut(after)) => Self::TimedOutBeforeCommit {
                step: phase.step(),
                after,
            },
        }
    }

    /// Whether the sender had committed the frame when it failed.
    pub(crate) fn committed(&self) -> bool {
        matches!(
            self,
            Self::LostAfterCommit(_) | Self::TimedOutAfterCommit(_)
        )
    }

    /// Whether the connection is the cause, the only cause that a second send on a new connection
    /// can mend.
    pub(crate) fn connection_lost(&self) -> bool {
        matches!(self, Self::LostBeforeCommit(_) | Self::LostAfterCommit(_))
    }
}

impl fmt::Display for SendFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotTaken => formatter.write_str("the peer did not take the frame"),
            Self::LostBeforeCommit(why) => {
                write!(formatter, "unicast stream failed before the commit: {why}")
            }
            Self::TimedOutBeforeCommit { step, after } => {
                write!(formatter, "{SEND_TIMED_OUT} after {after:?}: {step}")
            }
            Self::LostAfterCommit(why) => {
                write!(formatter, "unicast stream failed after the commit: {why}")
            }
            Self::TimedOutAfterCommit(after) => write!(
                formatter,
                "{SEND_TIMED_OUT} after {after:?}: the peer did not end the frame"
            ),
        }
    }
}

impl error::Error for SendFault {}

#[cfg(kani)]
mod proofs;
