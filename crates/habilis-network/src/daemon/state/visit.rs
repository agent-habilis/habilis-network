//! What the decisions about the visit of this member to the rendezvous read, and the two decisions.

/// What the decisions about the visit of this member to the rendezvous read: the facts about the rendezvous
/// link and the three times of a visit, with the count of links to other members. The decisions are pure
/// functions of it, and the caller passes the clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VisitFacts<Time> {
    /// This process co-hosts the rendezvous.
    pub(crate) hosts: bool,
    /// The gossip overlay links the member to the rendezvous.
    pub(crate) linked: bool,
    /// The member let go of the rendezvous link on purpose.
    pub(crate) released: bool,
    /// The end of the comeback window of a return that is owed, if one is.
    pub(crate) comeback_until: Option<Time>,
    /// The end of the stay of a visit, if one is paid.
    pub(crate) dwell_until: Option<Time>,
    /// How many links to other members the member holds.
    pub(crate) links: usize,
    /// How many links to other members let the member go.
    pub(crate) release_links: usize,
}

impl<Time: Copy + Ord> VisitFacts<Time> {
    /// Whether the member holds the rendezvous link, or comes back to it: always on the host, while a return is
    /// owed and its window runs, and while it has fewer links to others than it needs to let go.
    pub(crate) fn wanted(&self, now: Time) -> bool {
        self.hosts
            || self.comeback_until.is_some_and(|until| now < until)
            || self.links < self.release_links
    }

    /// Whether the member lets go of the rendezvous: it holds the link, has not let go yet, is not the host, has
    /// links enough to others, and has stayed as long as its visit lasts.
    pub(crate) fn should_release(&self, now: Time) -> bool {
        self.linked
            && !self.released
            && !self.hosts
            && self.links >= self.release_links
            && self.dwell_until.is_none_or(|until| now >= until)
    }
}

#[cfg(kani)]
mod proofs;
