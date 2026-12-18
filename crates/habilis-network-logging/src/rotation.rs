//! When the log file rotates, how long a failed rotation waits, and when the pending buffer spills.

/// Whether the attached file rotates: `max == 0` disables rotation, otherwise at the cap.
pub(crate) fn is_due(written: u64, max: u64) -> bool {
    max != 0 && written >= max
}

/// The count of bytes written that a failed rotation leaves, so that the next attempt comes after another eighth of the
/// cap and not on every line: a full disk fails each attempt, and each costs two renames and an open. The wait is
/// at least one byte, so a cap under eight bytes defers the next attempt too. `max` is not 0: rotation is on.
pub(crate) fn written_after_failure(max: u64) -> u64 {
    max - max.div_ceil(8)
}

/// What a write does to the pending buffer, which holds what was logged before the file is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingStep {
    /// The bytes fit under the cap: they join the buffer.
    Keep,
    /// The buffer and the bytes pass the cap: both go to stderr, which the sink writes to from then on.
    Spill,
}

impl PendingStep {
    /// The step for `incoming` bytes when the buffer holds `buffered`, under `cap`. No sum overflows.
    pub(crate) fn of(buffered: usize, incoming: usize, cap: usize) -> Self {
        if buffered
            .checked_add(incoming)
            .is_none_or(|total| total > cap)
        {
            Self::Spill
        } else {
            Self::Keep
        }
    }
}

#[cfg(kani)]
mod proofs;
