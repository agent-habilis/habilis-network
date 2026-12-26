//! Whether a known member is free to be asked for a link, in each pass that asks one.

use std::fmt;

/// A reason that a member is not free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hold {
    /// The member is the rendezvous: a beacon is no member to graft.
    Rendezvous,
    /// A gossip link to the member is up.
    Linked,
    /// A probe of the direct path to the member is in flight.
    Pending,
    /// The member is on its relink cooldown.
    Cooldown,
    /// The member refused a graft and its backoff has not ended.
    Blocked,
    /// The relay is lookup only, and no probe has shown a direct path to the member.
    Unproven,
}

impl Hold {
    const ALL: [Self; 6] = [
        Self::Rendezvous,
        Self::Linked,
        Self::Pending,
        Self::Cooldown,
        Self::Blocked,
        Self::Unproven,
    ];

    fn bit(self) -> u8 {
        match self {
            Self::Rendezvous => 0b00_0001,
            Self::Linked => 0b00_0010,
            Self::Pending => 0b00_0100,
            Self::Cooldown => 0b00_1000,
            Self::Blocked => 0b01_0000,
            Self::Unproven => 0b10_0000,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Rendezvous => "rendezvous",
            Self::Linked => "linked",
            Self::Pending => "pending",
            Self::Cooldown => "cooldown",
            Self::Blocked => "blocked",
            Self::Unproven => "unproven",
        }
    }
}

/// The set of reasons that hold for one member.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Holds(u8);

impl Holds {
    /// The set of the reasons that are true among `facts`.
    #[must_use]
    pub(crate) fn holding(facts: impl IntoIterator<Item = (Hold, bool)>) -> Self {
        let mut bits = 0;
        for (hold, holds) in facts {
            if holds {
                bits |= hold.bit();
            }
        }
        Self(bits)
    }

    /// Whether `hold` is in the set.
    #[must_use]
    pub(crate) fn contains(self, hold: Hold) -> bool {
        self.0 & hold.bit() != 0
    }

    fn keeping(self, pass: Pass) -> Self {
        Self(self.0 & pass.filters().0)
    }
}

impl fmt::Display for Holds {
    /// The names of the reasons joined by `+`.
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for hold in Hold::ALL {
            if self.contains(hold) {
                if !first {
                    out.write_str("+")?;
                }
                out.write_str(hold.name())?;
                first = false;
            }
        }
        Ok(())
    }
}

/// A pass that asks members for a link. Each pass drops the members that hold one of its filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pass {
    /// The fill tick, and the reclaim tick of a node that lost every link.
    Fill,
    /// The starved `Join` of a node with no link: a member that the payload can reach.
    Join,
    /// The retry of the alive tick. `distrust_links` keeps the linked members too, after a resume.
    Retry {
        /// The links are not trusted: a linked member is retried.
        distrust_links: bool,
    },
    /// The offers of `WebRTC` sessions after a round ended. The cooldown limits how often a member is asked for a link.
    /// A session is no link, and the wait after a failed round limits how often it is offered.
    Offer,
}

impl Pass {
    fn filters(self) -> Holds {
        match self {
            Self::Fill => Holds::holding([
                (Hold::Rendezvous, true),
                (Hold::Linked, true),
                (Hold::Cooldown, true),
                (Hold::Blocked, true),
            ]),
            Self::Join => Holds::holding([
                (Hold::Rendezvous, true),
                (Hold::Linked, true),
                (Hold::Unproven, true),
            ]),
            Self::Retry { distrust_links } => Holds::holding([
                (Hold::Rendezvous, true),
                (Hold::Linked, !distrust_links),
                (Hold::Pending, true),
                (Hold::Cooldown, true),
                (Hold::Blocked, true),
            ]),
            Self::Offer => Holds::holding([
                (Hold::Rendezvous, true),
                (Hold::Linked, true),
                (Hold::Pending, true),
                (Hold::Blocked, true),
            ]),
        }
    }
}

/// Whether a member is asked by a pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Candidacy {
    /// The pass asks the member.
    Candidate,
    /// The pass drops the member, for these reasons.
    Held(Holds),
}

impl Candidacy {
    /// The candidacy of a member with `holds` in `pass`. One rule serves the filter of the pass and the
    /// line of the log that names a filter, so the line cannot disagree with the pass.
    pub(crate) fn of(holds: Holds, pass: Pass) -> Self {
        let kept = holds.keeping(pass);
        if kept == Holds::default() {
            Self::Candidate
        } else {
            Self::Held(kept)
        }
    }
}

impl fmt::Display for Candidacy {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Candidate => out.write_str("candidate"),
            Self::Held(holds) => holds.fmt(out),
        }
    }
}

/// The index, in a list that is sorted by lane, of the member that a pick chooses: the pick wraps
/// around the first group, the members that share the lane of the first one. Natives sort before
/// browsers, so a browser is picked only when no native is free. `None` for an empty list.
pub(crate) fn pick_in_first_group<Lane: Eq + Copy>(sorted: &[Lane], pick: usize) -> Option<usize> {
    let first = sorted.first()?;
    let group = sorted.iter().take_while(|lane| *lane == first).count();
    pick.checked_rem(group)
}

#[cfg(kani)]
mod proofs;
