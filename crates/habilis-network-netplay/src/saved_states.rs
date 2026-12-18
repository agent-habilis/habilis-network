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
use std::num::NonZeroUsize;
#[derive(Clone)]
pub(crate) struct SavedStates<S> {
    cells: Vec<StateCell<S>>,
    /// How many cells the ring has: at least two, so the ring is never empty and a position in it is a remainder.
    capacity: NonZeroUsize,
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
        let capacity = ring_capacity(max_prediction);
        Self {
            cells: (0..capacity.get()).map(|_| StateCell::default()).collect(),
            capacity,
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
        let (slot, head) = place(
            self.cells.iter().map(StateCell::frame),
            self.capacity,
            self.head,
            frame,
        );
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

/// The cells of a ring for a prediction window of `max_prediction`: two more, one for the frame being simulated and one so
/// the oldest confirmed frame is reachable while the newest is written. It saturates, and it is never zero.
fn ring_capacity(max_prediction: usize) -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(max_prediction.saturating_add(1))
}

/// Where the state of `frame` goes in a ring of `cells` cells that hold `frames` and whose next free cell is `head`: the cell
/// that already holds `frame`, with the ring where it was, or else the cell at `head` with the ring one further on. A ring has
/// a cell, so the step around it is a remainder that cannot divide by zero.
fn place(
    mut frames: impl Iterator<Item = Frame>,
    cells: NonZeroUsize,
    head: usize,
    frame: Frame,
) -> (usize, usize) {
    if frame != Frame::NULL
        && let Some(held) = frames.position(|held| held == frame)
    {
        return (held, head);
    }
    (head, head.saturating_add(1) % cells)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::{place, ring_capacity};
    use crate::frame::Frame;

    /// A ring has two cells more than its window, whatever the window: an empty ring, which a position could not be taken in,
    /// is not a value.
    #[test]
    fn a_ring_has_two_cells_more_than_its_window_and_never_none() {
        assert_eq!(ring_capacity(0).get(), 2, "no prediction is two cells");
        assert_eq!(ring_capacity(8).get(), 10, "a window of eight is ten cells");
        assert_eq!(
            ring_capacity(usize::MAX).get(),
            usize::MAX,
            "a window that fills usize saturates and is not zero"
        );
    }

    #[test]
    fn a_ring_of_one_cell_wraps_to_itself() {
        let one = NonZeroUsize::MIN;
        let held = [Frame::NULL];
        assert_eq!(
            place(held.into_iter(), one, 0, Frame::new(3)),
            (0, 0),
            "the only cell is the next cell"
        );
    }
}
