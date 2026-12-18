//! What a writer does with a cell, by the state of its hop.

use super::hop_state::HopState;

/// What one turn of a writer does with the cells that it has in hand, one value for all of them. It is read from
/// the state of the hop after the writer settled it, so the cell that was taken this turn and the cell that
/// waited are treated alike, the one that waited first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Turn {
    /// The hop is admitted: the cells are written to the stream.
    Write,
    /// The hop waits for a direct path: a cell that is in hand is kept, and the queue is not read, so the cells
    /// stay in its bounded channel.
    Wait,
    /// The hop is stuck: the cells in hand and the cells of the queue are dropped and counted.
    Discard,
}

impl Turn {
    /// The turn of a writer whose hop is in `state`.
    pub(super) fn of<Stamp>(state: &HopState<Stamp>) -> Self {
        match state {
            HopState::Admit => Self::Write,
            HopState::Wait { .. } => Self::Wait,
            HopState::Stuck => Self::Discard,
        }
    }

    /// Whether the writer reads its queue: not while the hop waits, which is also when it may hold a cell, so a
    /// cell is read only when none is held.
    pub(super) fn reads_queue(self) -> bool {
        self != Self::Wait
    }
}

#[cfg(kani)]
mod proofs;
