//! The pure half of the browser's wait for ICE gathering: when the candidates in hand are enough.

mod candidates;
mod expects;
mod gather_step;

// Read by the browser's wait.
#[cfg(feature = "web")]
pub(crate) use candidates::Candidates;
#[cfg(feature = "web")]
pub(crate) use expects::Expects;
#[cfg(feature = "web")]
pub(crate) use gather_step::{GatherStep, gather_step};
