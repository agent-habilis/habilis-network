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

#[cfg(test)]
mod tests {
    use super::{PendingStep, is_due, written_after_failure};

    /// A cap of 0 turns rotation off whatever was written, and below the cap nothing rotates; at the cap it does.
    #[test]
    fn a_file_rotates_at_its_cap_and_never_with_no_cap() {
        assert!(!is_due(5, 0), "a cap of 0 disables rotation");
        assert!(!is_due(0, 10), "an empty file is not due");
        assert!(!is_due(9, 10), "one byte under the cap is not due");
        assert!(is_due(10, 10), "the cap itself is due");
        assert!(is_due(11, 10), "past the cap is due");
    }

    /// The wait after a failed rotation is an eighth of the cap, at least one byte.
    #[test]
    fn a_failed_rotation_waits_an_eighth_of_the_cap_and_at_least_one_byte() {
        assert_eq!(written_after_failure(80), 70, "an eighth of 80 is 10");
        assert_eq!(
            written_after_failure(81),
            70,
            "an eighth rounds up: 11 of 81"
        );
        assert_eq!(
            written_after_failure(1),
            0,
            "a cap of one byte waits one byte"
        );
    }

    /// The buffer spills when the bytes pass the cap, not when they reach it, and a sum that overflows spills.
    #[test]
    fn the_pending_buffer_spills_only_past_its_cap() {
        assert_eq!(
            PendingStep::of(4, 6, 10),
            PendingStep::Keep,
            "the cap itself fits"
        );
        assert_eq!(
            PendingStep::of(4, 7, 10),
            PendingStep::Spill,
            "one byte past the cap spills"
        );
        assert_eq!(
            PendingStep::of(0, 0, 0),
            PendingStep::Keep,
            "nothing under a cap of 0 fits"
        );
        assert_eq!(
            PendingStep::of(usize::MAX, 1, usize::MAX),
            PendingStep::Spill,
            "an overflow spills"
        );
    }
}
