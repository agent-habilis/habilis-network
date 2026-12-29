use crate::lookup::Generation;
use crate::util::clock::Instant;

use super::{ProbePurpose, WhoAnswer};

/// An ask of who serves the rendezvous: why it runs, and the state that its answer goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ask {
    pub(crate) purpose: ProbePurpose,
    /// The generation that this state had when the ask started.
    pub(crate) state: Generation,
}

/// The answer of an ask that ended. It comes seconds after the ask started, so nothing gives it
/// without the question whether it is still awaited.
#[derive(Debug)]
#[must_use]
pub(crate) struct AskOutcome {
    ask: Ask,
    answer: WhoAnswer,
    /// When the ask started.
    pub(crate) asked_at: Instant,
}

impl AskOutcome {
    pub(crate) fn new(ask: Ask, answer: WhoAnswer, asked_at: Instant) -> Self {
        Self {
            ask,
            answer,
            asked_at,
        }
    }

    /// Why the ask ran, and its answer, if `awaited` says so of the ask.
    pub(crate) fn read(
        self,
        awaited: impl FnOnce(Ask) -> bool,
    ) -> Option<(ProbePurpose, WhoAnswer)> {
        let Self { ask, answer, .. } = self;
        if awaited(ask) {
            return Some((ask.purpose, answer));
        }
        tracing::debug!(
            target: "habilis_network::beacon",
            purpose = ?ask.purpose,
            "nothing awaits the answer of this ask any more; dropped"
        );
        None
    }

    /// [`Self::read`] for a test of an ask that has no loop.
    #[cfg(test)]
    pub(crate) fn into_parts(self) -> (ProbePurpose, WhoAnswer) {
        (self.ask.purpose, self.answer)
    }
}
