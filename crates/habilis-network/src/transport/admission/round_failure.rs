//! Why a signalling round gave no session.

use std::sync::{Arc, OnceLock};

use crate::lookup::EndpointError;

/// The error that a round ended with, shared by its slot and each caller that waits for it. A caller keeps its own
/// handle, because the slot can hold the next round, or be gone, before the caller looks. It is empty while the round
/// runs, and when the round ended in a session, or was dropped or given up.
#[derive(Debug, Clone, Default)]
pub(crate) struct RoundFailure(
    // the round that fails writes it, and each caller that waits reads it
    Arc<OnceLock<EndpointError>>,
);

impl RoundFailure {
    /// The round failed with `error`. Only the first note counts.
    pub(crate) fn note(&self, error: &EndpointError) {
        let _ = self.0.set(error.clone());
    }

    /// The error that the round ended with, if it failed.
    pub(crate) fn error(&self) -> Option<EndpointError> {
        self.0.get().cloned()
    }
}
