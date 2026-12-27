//! Whether this run has begun to bind a beacon.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Set before the first bind of a beacon starts and never cleared. A claim, a shed and the close
/// of a shed beacon run beside the loop and the endpoint's hook, so "we host it now" is read too
/// late. From the first bind on, nothing that carries the rendezvous identity says that another
/// process holds it.
#[derive(Debug, Clone, Default)]
// Arc: the run's bind paths set it and the admission table reads it.
pub(crate) struct BeaconBegun(Arc<AtomicBool>);

impl BeaconBegun {
    pub(crate) fn set(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub(crate) fn is_set(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
