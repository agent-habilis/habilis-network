//! What the last reading of the public rendezvous said about its beacon.

use crate::beacon::BeaconNumber;

/// What the readings of the rendezvous said so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HolderReading {
    /// The last beacon that an answer named. A free reading keeps it: only so is the next beacon known as another one.
    beacon: Option<BeaconNumber>,
    /// Whether the last reading found the rendezvous held.
    held: bool,
}

/// What a new reading of a held rendezvous says against the reading before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HolderNews {
    /// The same beacon as before, as far as the 2 answers say.
    Same,
    /// The first reading that found the rendezvous held, or the first one after it was free.
    Appeared,
    /// Another beacon than before, of another member or of the same one.
    Changed,
}

impl HolderReading {
    /// Take in a reading that found the rendezvous held, by `beacon` if the answer named it.
    pub(crate) fn note_held(&mut self, beacon: Option<BeaconNumber>) -> HolderNews {
        let before = *self;
        *self = Self {
            beacon: beacon.or(before.beacon),
            held: true,
        };
        match (before.beacon, beacon) {
            (Some(old), Some(new)) if old != new => HolderNews::Changed,
            _ if before.held => HolderNews::Same,
            _ => HolderNews::Appeared,
        }
    }

    /// Take in a reading that found the rendezvous free, or an event that makes the last reading old.
    pub(crate) fn note_free(&mut self) {
        self.held = false;
    }
}

#[cfg(test)]
mod tests {
    use super::{HolderNews, HolderReading};
    use crate::beacon::BeaconNumber;

    /// Only another beacon than the last one that an answer named is a change, also when the rendezvous was free in
    /// between. An answer with no name says nothing new about a beacon that is known, and a name that comes later is no
    /// other beacon.
    #[test]
    fn a_reading_is_news_only_when_the_beacon_is_another_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let first = Some(BeaconNumber(1));
        let second = Some(BeaconNumber(2));
        let mut reading = HolderReading::default();
        for (free_before, answer, news) in [
            (false, None, HolderNews::Appeared),
            (false, first, HolderNews::Same),
            (false, first, HolderNews::Same),
            (false, None, HolderNews::Same),
            (false, second, HolderNews::Changed),
            (false, None, HolderNews::Same),
            (false, first, HolderNews::Changed),
            (true, first, HolderNews::Appeared),
            (true, second, HolderNews::Changed),
            (true, None, HolderNews::Appeared),
            (false, first, HolderNews::Changed),
        ] {
            if free_before {
                reading.note_free();
            }
            assert_eq!(
                reading.note_held(answer),
                news,
                "the answer {answer:?}, free before it: {free_before}"
            );
        }
    }
}
