//! The rollback window: the last N frames of saved state.
//!
//! Rollback can only reach as far back as there is a saved state to reach,
//! so this ring is what actually bounds `max_prediction`. Sized two larger
//! than the prediction window: one for the frame currently being simulated,
//! one so the oldest confirmed frame is still reachable while the newest is
//! being written.

use crate::frame::Frame;
use crate::request::StateCell;

use std::fmt;
#[derive(Clone)]
pub(crate) struct SavedStates<S> {
    cells: Vec<StateCell<S>>,
    head: usize,
}

impl<S> fmt::Debug for SavedStates<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let capacity = self.cells.len();
        formatter
            .debug_struct("SavedStates")
            .field("capacity", &capacity)
            .field("head", &self.head)
            .finish_non_exhaustive()
    }
}

impl<S> SavedStates<S> {
    pub(crate) fn new(max_prediction: usize) -> Self {
        let capacity = max_prediction + 2;
        Self {
            cells: (0..capacity).map(|_| StateCell::default()).collect(),
            head: 0,
        }
    }

    /// The cell `frame`'s state should be written into.
    ///
    /// Reuses the cell already holding `frame` if there is one, rather than
    /// advancing the ring. That matters during a rollback: re-simulating a
    /// frame must *replace* its saved state, not leave a second cell
    /// claiming the same frame for [`Self::by_frame`] to pick between.
    pub(crate) fn push(&mut self, frame: Frame) -> StateCell<S> {
        let (slot, head) = place(self.cells.iter().map(StateCell::frame), self.head, frame);
        self.head = head;
        self.cells[slot].clone()
    }

    /// The cell holding `frame`, if it is still inside the window.
    pub(crate) fn by_frame(&self, frame: Frame) -> Option<StateCell<S>> {
        if frame == Frame::NULL {
            return None;
        }
        self.cells
            .iter()
            .find(|cell| cell.frame() == frame)
            .cloned()
    }
}

/// Where the state of `frame` goes in a ring whose cells hold `frames` and whose next free cell is
/// `head`: the cell that already holds `frame`, with the ring where it was, or else the cell at `head`
/// with the ring one further on.
fn place(
    mut frames: impl ExactSizeIterator<Item = Frame>,
    head: usize,
    frame: Frame,
) -> (usize, usize) {
    let cells = frames.len();
    if frame != Frame::NULL
        && let Some(held) = frames.position(|held| held == frame)
    {
        return (held, head);
    }
    (head, (head + 1) % cells)
}

#[cfg(kani)]
mod proofs;
