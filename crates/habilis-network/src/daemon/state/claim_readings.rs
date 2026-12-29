//! What the asks before a claim read of the public rendezvous.

use crate::beacon::{Ask, ProbePurpose};
use crate::lookup::Generation;

/// The readings of the asks before a claim, in one arbitration of the rendezvous.
///
/// Every reopen or settle of the rendezvous identity starts a new arbitration, with new readings
/// (`EventLoopState::forget_rendezvous_verdict`, `EventLoopState::note_known_holder`), and so does the
/// answer of a door that holds the claim back (`daemon/door_links.rs`). The answer of an ask that ran
/// before is no reading of the new one.
#[derive(Debug)]
pub(crate) struct ClaimReadings {
    generation: Generation,
    /// Whether the ask before read the rendezvous as free. A claim needs two such readings: a single
    /// one may have landed inside the window in which a live beacon lets go and claims again, and a
    /// claim on it is what created rival copies that shed each other indefinitely.
    pub(crate) read_free: bool,
    /// Whether that ask started in the reclaim window. The second ask then starts at the next reclaim tick, after the
    /// window too: the window says when the first ask can start, and not how long an ask can take.
    pub(crate) second_is_due: bool,
}

impl Default for ClaimReadings {
    fn default() -> Self {
        Self {
            generation: Generation::next(),
            read_free: false,
            second_is_due: false,
        }
    }
}

impl ClaimReadings {
    /// The ask whose answer goes to these readings.
    pub(crate) fn ask(&self) -> Ask {
        Ask {
            purpose: ProbePurpose::BeforeClaim,
            state: self.generation,
        }
    }
}
