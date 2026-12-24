//! The peers that refuse our nickname. A node that refuses us says so again each alive period, so an entry
//! that is not said again ends: no frame has to say that a refusal is over.

use std::collections::HashMap;

use crate::protocol::AuthorKey;
use crate::util::clock::Instant;
use crate::util::tuning::ALIVE_TIMEOUT;

/// Who said that it refuses us.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Refuser {
    /// A member of the roster.
    Peer(AuthorKey),
    /// A session outside the roster that claims our nickname: the other node of the 2. All such sessions
    /// count as 1, whatever their number.
    Twin,
}

#[derive(Debug, Clone, Copy)]
struct Notice {
    at: Instant,
    silent_secs: Option<u64>,
}

impl Notice {
    fn holds(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.at) < ALIVE_TIMEOUT
    }
}

#[derive(Debug, Default)]
pub(crate) struct Refusals {
    peers: HashMap<AuthorKey, Notice>,
    twin: Option<Notice>,
    told_by_a_peer: bool,
}

/// What [`Refusals`] adds up to at one instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tally {
    pub(crate) peers_that_refuse: usize,
    pub(crate) twin_refuses: bool,
    pub(crate) silent_secs: Option<u64>,
}

impl Refusals {
    pub(crate) fn note(&mut self, from: Refuser, silent_secs: Option<u64>, now: Instant) {
        self.peers.retain(|_, notice| notice.holds(now));
        let notice = Notice {
            at: now,
            silent_secs,
        };
        match from {
            Refuser::Peer(key) => {
                self.peers.insert(key, notice);
            }
            Refuser::Twin => self.twin = Some(notice),
        }
    }

    /// Whether a refusal that holds now is news to the node: the first of a run of refusals, or the first of a member
    /// of the roster after only the other node of the nickname refused, because that one says which node must
    /// change. At most 2 reports for 1 run.
    pub(crate) fn news(&mut self, held_before: bool, by_a_peer: bool) -> bool {
        let news = !held_before || (by_a_peer && !self.told_by_a_peer);
        self.told_by_a_peer = by_a_peer || (held_before && self.told_by_a_peer);
        news
    }

    /// The refusals that hold at `now`, or `None` when none does. A refuser that left the roster does not
    /// count.
    pub(crate) fn tally(
        &self,
        now: Instant,
        is_peer: impl Fn(&AuthorKey) -> bool,
    ) -> Option<Tally> {
        let holds = |(key, notice): &(&AuthorKey, &Notice)| notice.holds(now) && is_peer(key);
        let held = self.peers.iter().filter(holds);
        let from_peers: Vec<&Notice> = held.map(|(_, notice)| notice).collect();
        let silences = from_peers.iter();
        let silences = silences.filter_map(|notice| notice.silent_secs);
        let tally: Tally = Tally {
            peers_that_refuse: from_peers.len(),
            twin_refuses: self.twin.is_some_and(|notice| notice.holds(now)),
            silent_secs: silences.max(),
        };
        (tally.peers_that_refuse > 0 || tally.twin_refuses).then_some(tally)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Refusals, Refuser, Tally};
    use crate::protocol::AuthorKey;
    use crate::util::clock::Instant;
    use crate::util::tuning::ALIVE_TIMEOUT;

    fn key(seed: u8) -> AuthorKey {
        AuthorKey::from_bytes([seed; 32])
    }

    #[test]
    fn a_refusal_ends_when_it_is_not_said_again() {
        let start = Instant::now();
        let mut refusals = Refusals::default();
        refusals.note(Refuser::Peer(key(1)), None, start);
        let near_the_end = start + ALIVE_TIMEOUT.saturating_sub(Duration::from_secs(1));
        assert!(
            refusals.tally(near_the_end, |_| true).is_some(),
            "a refusal ended before an alive timeout"
        );
        assert_eq!(
            refusals.tally(start + ALIVE_TIMEOUT, |_| true),
            None,
            "a refusal that was not said again holds after an alive timeout"
        );
    }

    #[test]
    fn a_refuser_counts_only_while_it_is_in_the_roster() {
        let now = Instant::now();
        let mut refusals = Refusals::default();
        refusals.note(Refuser::Peer(key(1)), Some(40), now);
        refusals.note(Refuser::Peer(key(2)), None, now);
        assert_eq!(
            refusals.tally(now, |peer| *peer == key(1)),
            Some(Tally {
                peers_that_refuse: 1,
                twin_refuses: false,
                silent_secs: Some(40),
            }),
            "only the refuser in the roster counts"
        );
        assert_eq!(
            refusals.tally(now, |_| false),
            None,
            "a refuser that left the roster still counts"
        );
    }

    #[test]
    fn many_sessions_of_our_nickname_count_as_one() {
        let now = Instant::now();
        let mut refusals = Refusals::default();
        for _ in 0..3 {
            refusals.note(Refuser::Twin, None, now);
        }
        assert_eq!(
            refusals.tally(now, |_| true),
            Some(Tally {
                peers_that_refuse: 0,
                twin_refuses: true,
                silent_secs: None,
            }),
            "3 sessions of our nickname are 1 refuser"
        );
    }
}
