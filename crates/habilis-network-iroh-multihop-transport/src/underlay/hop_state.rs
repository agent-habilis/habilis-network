//! How the gate of this node sees the connection to one next hop.

use std::mem;

use n0_future::time::Instant;

/// How the gate of this node sees the connection to one next hop.
///
/// The hop is in one of three states, and only the third leaves the candidates of a cell:
///
/// - `Admit`: a selected path that is not the relay, and the gate may read it. Cells go out.
/// - `Wait`: no such path now, whatever the history of the connection: a path came and was lost, or none
///   came yet. The hop stays a candidate, behind every hop that admits. Its cells wait in the bounded queue of
///   its writer, and the wait ends when a path is selected, when the connection closes, or at the deadline.
/// - `Stuck`: the wait lasted the deadline. The hop is no candidate and is not advertised as a link, and the
///   cells that waited are dropped and counted.
#[derive(Debug, Clone, Copy)]
pub(super) enum HopState<Stamp = Instant> {
    /// A selected path that is not the relay.
    Admit,
    /// No such path now, since `since`.
    Wait { since: Stamp },
    /// The wait lasted the deadline.
    Stuck,
}

/// The state after a step of the gate, and whether the hop changed state (the time of a wait aside): each change
/// of state raises the gate generation, and no step that keeps the state does.
#[derive(Debug, Clone, Copy)]
pub(super) struct HopStep<Stamp = Instant> {
    /// The state of the hop after the step.
    pub(super) next: HopState<Stamp>,
    /// The hop is in another state than before.
    pub(super) moved: bool,
}

impl<Stamp: Copy> HopState<Stamp> {
    /// Whether two states are the same state, the time of a wait aside.
    fn same_kind(self, other: Self) -> bool {
        mem::discriminant(&self) == mem::discriminant(&other)
    }

    /// Whether the hop is not admitted: a hop that leaves the table in this state, or is replaced in it, is a
    /// change of the candidates.
    pub(super) fn is_off_the_gate(self) -> bool {
        !matches!(self, Self::Admit)
    }

    /// The step when the gate does not admit the hop at `now`. A hop that admitted goes into wait. A hop that has
    /// waited for the deadline (`waited_long_enough` of the time it began to wait) is stuck, and stays stuck.
    pub(super) fn not_admitted(
        self,
        now: Stamp,
        waited_long_enough: impl FnOnce(Stamp) -> bool,
    ) -> HopStep<Stamp> {
        match self {
            Self::Admit => HopStep {
                next: Self::Wait { since: now },
                moved: true,
            },
            Self::Wait { since } if waited_long_enough(since) => HopStep {
                next: Self::Stuck,
                moved: true,
            },
            Self::Wait { .. } | Self::Stuck => HopStep {
                next: self,
                moved: false,
            },
        }
    }

    /// The step when the gate admits the hop: it is admitted, and moved unless it was.
    pub(super) fn admitted(self) -> HopStep<Stamp> {
        HopStep {
            next: Self::Admit,
            moved: !self.same_kind(Self::Admit),
        }
    }
}

#[cfg(kani)]
mod proofs;
