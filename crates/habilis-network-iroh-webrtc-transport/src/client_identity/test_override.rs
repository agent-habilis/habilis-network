//! A per-thread identity for a test, because the process holds one identity for good. It makes
//! the loopback relay of the test ours too, so a test can see what a relay of ours gets.

use std::cell::RefCell;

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
}

/// Holds the override until it drops.
#[derive(Debug)]
pub struct Guard;

impl Drop for Guard {
    fn drop(&mut self) {
        OVERRIDE.with(|cell| *cell.borrow_mut() = Override::Real);
    }
}

/// Make this thread see `identity` (or none) as the identity of the process.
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
    OVERRIDE.with(|cell| !matches!(*cell.borrow(), Override::Real))
}
