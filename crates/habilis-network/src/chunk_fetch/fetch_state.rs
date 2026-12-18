//! What this node knows of the fetch of one value: whether it runs, waits or rests, and why it refused the bytes.

/// Why this node refused the bytes of a value, and whether another fetch can change that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Refusal {
    /// The reason that the operator reads.
    pub(super) reason: &'static str,
    /// The refusal depends on the bytes alone, and the bytes of a root do not change, so no fetch is made again.
    pub(super) for_good: bool,
}

/// Where the fetch of a value is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase<Time> {
    /// No fetch runs, and none waits: it can start at once, unless the refusal says no.
    Idle,
    /// A fetch runs, and will keep this many bytes.
    Running {
        /// The bytes of the chunks that the fetch will keep.
        size: u64,
    },
    /// The last fetch ended without the value, and the next one starts at `until`.
    Waits {
        /// When the wait ends.
        until: Time,
    },
}

/// The fetch of one value: its phase, and the refusal of its bytes, which stays through the phases until the value is
/// kept, so that the operator reads it while a new fetch runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FetchEntry<Time> {
    phase: Phase<Time>,
    refusal: Option<Refusal>,
}

impl<Time> Default for FetchEntry<Time> {
    fn default() -> Self {
        Self {
            phase: Phase::Idle,
            refusal: None,
        }
    }
}

impl<Time: Ord + Copy> FetchEntry<Time> {
    /// Whether a fetch cannot start at `now`: one runs, or the wait of the last one has not ended, or the bytes were
    /// refused for good.
    pub(super) fn blocked(&self, now: Time) -> bool {
        let waits = matches!(self.phase, Phase::Waits { until } if now < until);
        let refused_for_good = self.refusal.is_some_and(|refusal| refusal.for_good);
        matches!(self.phase, Phase::Running { .. }) || waits || refused_for_good
    }

    /// The bytes that the fetch keeps, if one runs.
    pub(super) fn running_size(&self) -> Option<u64> {
        match self.phase {
            Phase::Running { size } => Some(size),
            Phase::Idle | Phase::Waits { .. } => None,
        }
    }

    /// The refusal of the bytes, if there is one.
    pub(super) fn refusal(&self) -> Option<Refusal> {
        self.refusal
    }

    /// A fetch starts, and will keep `size` bytes.
    pub(super) fn started(self, size: u64) -> Self {
        Self {
            phase: Phase::Running { size },
            ..self
        }
    }

    /// The fetch ended without the value, and the next one waits until `until`: a fetch that failed always waits.
    pub(super) fn failed(self, until: Time) -> Self {
        Self {
            phase: Phase::Waits { until },
            ..self
        }
    }

    /// The fetch ended, and no wait follows: it rests until a pass starts it again.
    pub(super) fn ended(self) -> Self {
        Self {
            phase: Phase::Idle,
            ..self
        }
    }

    /// The bytes were refused for `refusal`. A refusal that can change waits until `retry_until`; one for good rests,
    /// and no fetch starts for it. Returns the entry, and whether this is the first refusal of the value.
    pub(super) fn refused(self, refusal: Refusal, retry_until: Time) -> (Self, bool) {
        let phase = if refusal.for_good {
            Phase::Idle
        } else {
            Phase::Waits { until: retry_until }
        };
        (
            Self {
                phase,
                refusal: Some(refusal),
            },
            self.refusal.is_none(),
        )
    }
}

#[cfg(kani)]
mod proofs;
