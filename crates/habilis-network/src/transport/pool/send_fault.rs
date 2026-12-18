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

/// How far a unicast send had got when it failed, before the commit. The commit, the finish of the stream, is the line
/// between the faults that are certain and the ones that are not, and a phase after it is not here: only the
/// [`Committed`](super::committed::Committed) frame builds a fault of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BeforeCommit {
    /// A stream is being opened.
    Opening,
    /// The length and the frame are being written, uncommitted.
    Writing,
    /// The frame is written and the peer is being waited for to hold it.
    AwaitingHeld,
    /// The stream is being finished, which is the commit.
    Finishing,
}

impl BeforeCommit {
    /// The step that a wait of this phase was on.
    fn step(self) -> &'static str {
        match self {
            Self::Opening => "no stream was opened",
            Self::Writing => "the peer read nothing",
            Self::AwaitingHeld => "the peer did not hold the frame",
            Self::Finishing => "the stream was not finished",
        }
    }
}

/// Why a unicast send failed before the commit.
#[derive(Debug)]
pub(super) enum SendCause {
    /// The connection ended, or its stream failed, for this reason.
    Lost(String),
    /// A wait of the send ended after this long.
    TimedOut(Duration),
    /// The peer reset the stream to say that it does not take the frame.
    SaidNo,
}

/// Why a unicast send failed after the commit. The peer cannot say no after it: it held the frame before.
#[derive(Debug)]
pub(super) enum AfterCause {
    /// The connection ended, or its stream failed, for this reason.
    Lost(String),
    /// The wait for the end of the peer ended after this long.
    TimedOut(Duration),
}

/// The proof that a frame was committed. Only a [`Committed`](super::committed::Committed) holds one, so no fault that
/// the sender cannot be sure of is built before the commit.
#[derive(Debug, Clone, Copy)]
pub(super) struct CommitToken(());

impl CommitToken {
    /// The token of a frame that was just committed.
    pub(super) fn new() -> Self {
        Self(())
    }
}

impl SendFault {
    /// The fault of a send that failed for `cause` in `phase`, before the commit: certain, the peer never takes the frame.
    pub(super) fn before(phase: BeforeCommit, cause: SendCause) -> Self {
        match cause {
            SendCause::SaidNo => Self::NotTaken,
            SendCause::Lost(why) => Self::LostBeforeCommit(why),
            SendCause::TimedOut(after) => Self::TimedOutBeforeCommit {
                step: phase.step(),
                after,
            },
        }
    }

    /// The fault of a send that failed for `cause` after the commit: not certain, the peer can have taken the frame.
    pub(super) fn after(_committed: CommitToken, cause: AfterCause) -> Self {
        match cause {
            AfterCause::Lost(why) => Self::LostAfterCommit(why),
            AfterCause::TimedOut(after) => Self::TimedOutAfterCommit(after),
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
