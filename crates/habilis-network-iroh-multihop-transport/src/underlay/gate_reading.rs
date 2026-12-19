//! When the relay gate reads the paths of a connection again, and when it says why it refuses.

use std::time::Duration;

/// What the relay gate does about the paths of its connection on one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reading {
    /// The rule allows the relay: the cell is admitted, and the paths are never read.
    NotNeeded,
    /// The last reading is recent enough: its paths stand.
    Reuse,
    /// There is no reading, or it is old: the paths are read again.
    Reread,
}

impl Reading {
    /// The step of a call. `age` is how old the last reading is, if there is one. A rule that allows the relay never reads.
    /// A reading that is `recheck` old or older is read again, and one that is younger stands.
    pub(super) fn of(allow_relay: bool, age: Option<Duration>, recheck: Duration) -> Self {
        match age {
            _ if allow_relay => Self::NotNeeded,
            Some(age) if age < recheck => Self::Reuse,
            Some(_) | None => Self::Reread,
        }
    }

    /// Whether a refusal is worth a log line: only a refusal, and only when it is new, a fresh reading or a verdict that
    /// moved. A call that reuses a reading and says no again is silent, so the cell path allocates nothing.
    pub(super) fn logs(self, last_admitted: Option<bool>, admitted: bool) -> bool {
        let changed = self == Self::Reread || last_admitted != Some(admitted);
        !admitted && changed
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Reading;

    /// A rule that allows the relay never reads; a reading younger than the recheck stands; one as old as it, or older, or none, is read again.
    #[test]
    fn a_reading_stands_only_while_it_is_younger_than_the_recheck() {
        let recheck = Duration::from_secs(10);
        let young = Some(Duration::from_secs(9));
        let equal = Some(recheck);
        let old = Some(Duration::from_secs(11));

        assert_eq!(
            Reading::of(true, None, recheck),
            Reading::NotNeeded,
            "relay allowed, no reading"
        );
        assert_eq!(
            Reading::of(true, young, recheck),
            Reading::NotNeeded,
            "relay allowed, a young reading"
        );
        assert_eq!(
            Reading::of(false, young, recheck),
            Reading::Reuse,
            "younger than the recheck"
        );
        assert_eq!(
            Reading::of(false, equal, recheck),
            Reading::Reread,
            "as old as the recheck"
        );
        assert_eq!(
            Reading::of(false, old, recheck),
            Reading::Reread,
            "older than the recheck"
        );
        assert_eq!(
            Reading::of(false, None, recheck),
            Reading::Reread,
            "no reading"
        );
    }

    /// Only a refusal is logged, and only when it is new: a fresh reading, or a verdict that moved.
    #[test]
    fn only_a_new_refusal_is_logged() {
        for last in [None, Some(false), Some(true)] {
            for reading in [Reading::NotNeeded, Reading::Reuse, Reading::Reread] {
                assert!(
                    !reading.logs(last, true),
                    "{reading:?} after {last:?}: an admission is not logged"
                );
            }
        }
        assert!(
            Reading::Reread.logs(Some(false), false),
            "a fresh reading that refuses again is logged"
        );
        assert!(
            !Reading::Reuse.logs(Some(false), false),
            "a reused reading that refuses again is silent"
        );
        assert!(
            Reading::Reuse.logs(Some(true), false),
            "a verdict that moved to a refusal is logged"
        );
        assert!(
            Reading::Reuse.logs(None, false),
            "the first refusal is logged"
        );
        assert!(
            !Reading::NotNeeded.logs(Some(false), false),
            "a call that never read is silent on a repeat"
        );
    }
}
