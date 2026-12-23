use crate::gossip::PathSummary;

/// The number of a direct-path probe of this node. A result names its probe, so the result of an older probe never
/// ends the mark of the probe that runs now.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) struct ProbeId(u64);

impl ProbeId {
    /// The number of the probe after this one.
    pub(crate) fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// What a linked peer's selected data path is, as last observed. A link
/// starts on the relay and migrates to a direct path once iroh punches one,
/// so a value taken at `NeighborUp` is a first reading, refreshed by the
/// census.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum DirectState {
    /// This probe of the peer is in flight; the peer is held off the overlay
    /// until it reports. A `WebRTC` round writes no mark: the admission table
    /// knows the rounds in flight.
    Pending(ProbeId),
    /// A hole-punched IP path or a custom transport (`WebRTC`, multihop).
    Direct,
    /// The relay is the only active path.
    RelayOnly,
}

impl DirectState {
    /// From a `conn_path` reading; `None` when the reading proves nothing.
    /// `Mixed` is such a reading: iroh keeps the relay path open beside a
    /// punched one, and `conn_path` cannot tell which is selected, so a mixed
    /// link is neither proven direct nor known relay-only.
    pub(crate) fn classify(summary: PathSummary) -> Option<Self> {
        match summary {
            PathSummary::Direct => Some(Self::Direct),
            PathSummary::Relay => Some(Self::RelayOnly),
            PathSummary::Mixed | PathSummary::Unknown => None,
        }
    }

    /// What a census reading `summary` makes of what is known. A reading fills a peer that has no state, and it promotes a
    /// relay-only link to direct (a path punched since). It never changes a probe verdict or a probe in flight: `Direct`
    /// stays direct, and a `Pending` peer waits for its probe, whatever the census read. `conn_path` cannot see which of
    /// several paths iroh selected, so a `Relay` reading is no news about a peer that was proven.
    pub(crate) fn after_reading(known: Option<Self>, summary: PathSummary) -> Option<Self> {
        match (known, Self::classify(summary)) {
            (None, reading) => reading,
            (Some(Self::RelayOnly), Some(Self::Direct)) => Some(Self::Direct),
            (known, _) => known,
        }
    }
}
