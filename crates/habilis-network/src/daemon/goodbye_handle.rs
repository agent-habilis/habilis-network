//! The part of a node that a page can still reach when it unloads.

use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{self};

/// What a goodbye did.
///
/// # Examples
///
/// A goodbye that was queued is not the same as one that found the node already leaving.
///
/// ```
/// use habilis_network::runtime::GoodbyeOutcome;
///
/// assert_ne!(GoodbyeOutcome::Queued, GoodbyeOutcome::AlreadyLeaving);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum GoodbyeOutcome {
    /// The loop got the quit. It sends the `Left` now, with no grace before it.
    Queued,
    /// No new quit is needed: a quit is already queued, or the loop has ended. This does not say a
    /// `Left` went out: a loop that ended by a crash or an error sent none. A second quit would
    /// not send a second `Left`, because the loop ends on the first.
    AlreadyLeaving,
}

/// A clone of the quit channel of a node, for the one call that must not wait: a goodbye. A
/// browser peer keeps it beside the node, because `depart` takes the node out and then sleeps for
/// its grace before it sends the quit, and a page that unloads in that sleep must still say goodbye.
///
/// # Examples
///
/// The handle is cheap to clone and `Send`.
///
/// ```
/// use habilis_network::runtime::GoodbyeHandle;
///
/// fn is_send<T: Send + Clone>() {}
/// is_send::<GoodbyeHandle>();
/// ```
#[derive(Debug, Clone)]
pub struct GoodbyeHandle {
    quit_tx: mpsc::Sender<()>,
}

impl GoodbyeHandle {
    pub(crate) fn new(quit_tx: mpsc::Sender<()>) -> Self {
        Self { quit_tx }
    }

    /// Ask the loop to quit now: it signs the `Left`, sends it, and ends. The call does not
    /// wait and does not await, so it is safe in the stack of a `pagehide` handler. It never
    /// fails: the outcome says whether the quit was queued.
    pub fn now(&self) -> GoodbyeOutcome {
        match self.quit_tx.try_send(()) {
            Ok(()) => GoodbyeOutcome::Queued,
            Err(TrySendError::Full(()) | TrySendError::Closed(())) => {
                GoodbyeOutcome::AlreadyLeaving
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::{GoodbyeHandle, GoodbyeOutcome};

    /// **The first goodbye is queued. A second one finds a quit queued, and that is not an error.**
    #[test]
    fn a_second_goodbye_finds_a_quit_queued() {
        let (quit_tx, mut quit_rx) = mpsc::channel(1);
        let handle = GoodbyeHandle::new(quit_tx);

        assert_eq!(
            handle.now(),
            GoodbyeOutcome::Queued,
            "the first goodbye is queued"
        );
        assert_eq!(
            handle.now(),
            GoodbyeOutcome::AlreadyLeaving,
            "a full channel holds a quit already"
        );
        assert_eq!(quit_rx.try_recv(), Ok(()), "the loop reads the one quit");
        assert!(quit_rx.try_recv().is_err(), "no second quit is queued");
    }

    /// **A goodbye to a loop that ended is already leaving.**
    #[test]
    fn a_goodbye_after_the_loop_ended_is_already_leaving() {
        let (quit_tx, quit_rx) = mpsc::channel(1);
        let handle = GoodbyeHandle::new(quit_tx);
        drop(quit_rx);

        assert_eq!(
            handle.now(),
            GoodbyeOutcome::AlreadyLeaving,
            "no loop reads the quit"
        );
    }
}
