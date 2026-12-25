use super::{LOOPBACK_IS_OURS, OVERRIDE, Override};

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
