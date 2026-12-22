//! A per-thread identity for a test, because the process holds one identity for good. It makes
//! the loopback relay of the test ours too, so a test can see what a relay of ours gets.

use std::cell::{Cell, RefCell};

use super::ClientIdentity;

/// What this thread sees as the identity of the process.
#[derive(Debug, Clone)]
enum Override {
    /// The real setting.
    Real,
    /// No identity.
    Unset,
    /// This identity.
    Set(ClientIdentity),
}

thread_local! {
    static OVERRIDE: RefCell<Override> = const { RefCell::new(Override::Real) };
    static LOOPBACK_IS_OURS: Cell<bool> = const { Cell::new(false) };
}

/// Holds the override until it drops.
#[derive(Debug)]
#[non_exhaustive]
#[must_use = "the override ends when the guard drops"]
pub struct Guard;

impl Drop for Guard {
    fn drop(&mut self) {
        OVERRIDE.with(|cell| *cell.borrow_mut() = Override::Real);
        LOOPBACK_IS_OURS.with(|cell| cell.set(false));
    }
}

/// Make this thread treat the loopback relay as one of ours, and leave the identity as the process
/// holds it. A test that goes through `set_client_identity` uses this one.
#[must_use = "the override ends when the guard drops"]
pub fn loopback_relay_is_ours() -> Guard {
    LOOPBACK_IS_OURS.with(|cell| cell.set(true));
    Guard
}

/// Make this thread see `identity` (or none) as the identity of the process.
#[must_use = "the override ends when the guard drops"]
pub fn set(identity: Option<ClientIdentity>) -> Guard {
    let value = identity.map_or(Override::Unset, Override::Set);
    OVERRIDE.with(|cell| *cell.borrow_mut() = value);
    Guard
}

/// The identity of this thread: the override, or the real setting.
pub(super) fn identity() -> Option<ClientIdentity> {
    match OVERRIDE.with(|cell| cell.borrow().clone()) {
        Override::Real => super::CLIENT_IDENTITY.get().cloned(),
        Override::Unset => None,
        Override::Set(identity) => Some(identity),
    }
}

pub(super) fn loopback_is_ours() -> bool {
    LOOPBACK_IS_OURS.with(Cell::get)
        || OVERRIDE.with(|cell| !matches!(*cell.borrow(), Override::Real))
}
