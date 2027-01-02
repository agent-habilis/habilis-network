//! What 1 peer holds in the ledger of the ceiling: its open links, and the 1 place that they share.

/// The place that the links of a peer take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(super) enum Place {
    /// A direct unit of the ceiling.
    Unit,
    /// No direct unit: the peer came above the ceiling, or no unit was free and no peer could go. It counts toward
    /// `2C` only.
    Extra,
}

/// 1 direct link to a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Link {
    /// The unicast QUIC connection.
    Quic,
    /// The `WebRTC` session.
    Session,
}

impl Link {
    /// This link, with no other one open.
    fn alone(self) -> Links {
        match self {
            Self::Quic => Links::Quic,
            Self::Session => Links::Session,
        }
    }

    /// The link that is not this one, with no other one open.
    fn other(self) -> Links {
        match self {
            Self::Quic => Links::Session,
            Self::Session => Links::Quic,
        }
    }
}

/// The direct links of a peer that are open. At least 1 is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(super) enum Links {
    /// The unicast QUIC connection.
    Quic,
    /// The `WebRTC` session.
    Session,
    /// Both.
    Both,
}

/// What a peer holds. The place belongs to the peer and not to a link, so a peer is never a unit and an extra at
/// the same time.
///
/// A new thing that a peer can hold is a variant here, and a new event is a [`Step`]. Both add a row or a column to
/// the table of the test below, and the 2 proofs of [`Standing`] in `ceiling/proofs.rs` must hold for them too.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(super) enum Standing {
    /// No link is open.
    #[default]
    Nothing,
    /// Direct links, and the place that they share.
    Direct { links: Links, place: Place },
    /// The connection was dialed through multihop alone, and the peer is pinned to it. It takes no unit. The pin ends
    /// with the connection, or when the peer becomes a gossip neighbor. The sends of the node go on that connection
    /// also with a session open. The ledger keeps 1 time of last use for each peer, so a send keeps both links open.
    Pinned { has_session: bool },
}

/// What happens to the links or to the place of 1 peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(super) enum Step {
    /// A unicast connection opened, for this place.
    QuicOpened(Place),
    /// A session opened, for this place.
    SessionOpened(Place),
    /// The connection of our multihop dial opened. The sends of the node use it, so it decides what the peer holds.
    PinnedOpened,
    /// The unicast connection ended.
    QuicClosed,
    /// The session ended.
    SessionClosed,
    /// The peer takes a free unit.
    Promoted,
    /// The peer gives its unit back and keeps its links.
    Demoted,
    /// The pin ends and the connection stays.
    Unpinned,
}

impl Standing {
    /// What the peer holds after `step`. A second link shares the place of the first one, and a unit covers both. A
    /// link that is open already changes nothing.
    pub(super) fn after(self, step: Step) -> Self {
        match step {
            Step::QuicOpened(place) => self.opened(Link::Quic, place),
            Step::SessionOpened(place) => self.opened(Link::Session, place),
            Step::PinnedOpened => Self::Pinned {
                has_session: self.has_session(),
            },
            Step::QuicClosed => self.closed(Link::Quic),
            Step::SessionClosed => self.closed(Link::Session),
            Step::Promoted => self.placed(Place::Unit),
            Step::Demoted => self.placed(Place::Extra),
            Step::Unpinned => match self {
                Self::Pinned { has_session } => Self::Direct {
                    links: if has_session {
                        Links::Both
                    } else {
                        Links::Quic
                    },
                    place: Place::Extra,
                },
                Self::Nothing | Self::Direct { .. } => self,
            },
        }
    }

    fn opened(self, link: Link, wanted: Place) -> Self {
        match self {
            Self::Nothing => Self::Direct {
                links: link.alone(),
                place: wanted,
            },
            Self::Direct { links, .. } if links != link.other() => self,
            Self::Direct { place, .. } => Self::Direct {
                links: Links::Both,
                place: if place == Place::Unit { place } else { wanted },
            },
            Self::Pinned { has_session } => Self::Pinned {
                has_session: has_session || link == Link::Session,
            },
        }
    }

    /// The other link keeps the place. A session that stays after its
    /// pinned connection never had a unit.
    fn closed(self, link: Link) -> Self {
        let is_quic = link == Link::Quic;
        match self {
            Self::Direct { links, .. } if links == link.alone() => Self::Nothing,
            Self::Direct {
                links: Links::Both,
                place,
            } => Self::Direct {
                links: link.other(),
                place,
            },
            Self::Nothing | Self::Direct { .. } => self,
            Self::Pinned { has_session: true } if is_quic => Self::Direct {
                links: Links::Session,
                place: Place::Extra,
            },
            Self::Pinned { .. } if is_quic => Self::Nothing,
            Self::Pinned { .. } => Self::Pinned { has_session: false },
        }
    }

    fn placed(self, place: Place) -> Self {
        match self {
            Self::Direct { links, .. } => Self::Direct { links, place },
            Self::Nothing | Self::Pinned { .. } => self,
        }
    }

    pub(super) fn has_quic(self) -> bool {
        match self {
            Self::Nothing => false,
            Self::Direct { links, .. } => links != Links::Session,
            Self::Pinned { .. } => true,
        }
    }

    pub(super) fn has_session(self) -> bool {
        match self {
            Self::Nothing => false,
            Self::Direct { links, .. } => links != Links::Quic,
            Self::Pinned { has_session } => has_session,
        }
    }

    pub(super) fn is_unit(self) -> bool {
        matches!(
            self,
            Self::Direct {
                place: Place::Unit,
                ..
            }
        )
    }

    pub(super) fn is_pinned(self) -> bool {
        matches!(self, Self::Pinned { .. })
    }

    /// Whether the peer holds a link that took no unit.
    pub(super) fn is_extra(self) -> bool {
        self != Self::Nothing && !self.is_unit()
    }
}

#[cfg(test)]
mod tests {
    use super::{Links, Place, Standing, Step};

    /// Each standing, with what each step makes of it, in the order of `STEPS`.
    #[test]
    fn each_step_of_each_standing_is_the_one_of_the_table() {
        const fn direct(links: Links, place: Place) -> Standing {
            Standing::Direct { links, place }
        }
        const NONE: Standing = Standing::Nothing;
        const QU: Standing = direct(Links::Quic, Place::Unit);
        const QE: Standing = direct(Links::Quic, Place::Extra);
        const SU: Standing = direct(Links::Session, Place::Unit);
        const SE: Standing = direct(Links::Session, Place::Extra);
        const BU: Standing = direct(Links::Both, Place::Unit);
        const BE: Standing = direct(Links::Both, Place::Extra);
        const PN: Standing = Standing::Pinned { has_session: false };
        const PS: Standing = Standing::Pinned { has_session: true };
        const STEPS: [Step; 10] = [
            Step::QuicOpened(Place::Unit),
            Step::QuicOpened(Place::Extra),
            Step::SessionOpened(Place::Unit),
            Step::SessionOpened(Place::Extra),
            Step::PinnedOpened,
            Step::QuicClosed,
            Step::SessionClosed,
            Step::Promoted,
            Step::Demoted,
            Step::Unpinned,
        ];
        let _guard = ::habilis_network_test_tracing::init();
        // 3 cells are decisions, and not the only possible answer:
        // - QE after `QuicOpened(Unit)` stays QE: a link that is open already changes nothing;
        // - SU after `PinnedOpened` is PS: a peer that a route serves gives its unit back;
        // - PS after `QuicClosed` is SE: the pin ends with its connection, and the session took no unit.
        let table: [(Standing, [Standing; 10]); 9] = [
            (NONE, [QU, QE, SU, SE, PN, NONE, NONE, NONE, NONE, NONE]),
            (QU, [QU, QU, BU, BU, PN, NONE, QU, QU, QE, QU]),
            (QE, [QE, QE, BU, BE, PN, NONE, QE, QU, QE, QE]),
            (SU, [BU, BU, SU, SU, PS, SU, NONE, SU, SE, SU]),
            (SE, [BU, BE, SE, SE, PS, SE, NONE, SU, SE, SE]),
            (BU, [BU, BU, BU, BU, PS, SU, QU, BU, BE, BU]),
            (BE, [BE, BE, BE, BE, PS, SE, QE, BU, BE, BE]),
            (PN, [PN, PN, PS, PS, PN, NONE, PN, PN, PN, QE]),
            (PS, [PS, PS, PS, PS, PS, SE, PN, PS, PS, BE]),
        ];
        for (standing, row) in table {
            assert_eq!(
                STEPS.map(|step| standing.after(step)),
                row,
                "{standing:?} after each step"
            );
        }
    }
}
