//! The slice pulls that this node sent and that wait for an answer.

use std::collections::HashMap;
use std::marker::PhantomData;

use habilis_network_protocol::{AuthorKey, Channel};
use habilis_network_util::clock::Instant;
use habilis_network_util::tuning::{DIGEST_PULL_TTL, DIGEST_PULLS_OPEN};
use iroh::EndpointId;

use crate::util::table::Table;

/// The pulls of this node, keyed by the holder endpoint, the channel and the author of the slice
/// that was asked for. A frame that answers a pull skips the duplicate gate and takes no token.
///
/// The key, the stamp of a pull and the two tables are parameters (the defaults are the real ones), so that a
/// proof runs the same code on small integers and arrays.
#[derive(Debug)]
pub(crate) struct OutstandingPulls<
    Holder = EndpointId,
    Rest = (Channel, AuthorKey),
    Stamp = Instant,
    Pulls = HashMap<(Holder, Rest), Stamp>,
    Open = HashMap<Holder, usize>,
> {
    pulls: Pulls,
    /// The open pulls of each holder, in all channels, kept beside `pulls` so that the cap is read in one step.
    open: Open,
    kinds: PhantomData<(Holder, Rest, Stamp)>,
}

impl<Holder, Rest, Stamp, Pulls: Default, Open: Default> Default
    for OutstandingPulls<Holder, Rest, Stamp, Pulls, Open>
{
    fn default() -> Self {
        Self {
            pulls: Pulls::default(),
            open: Open::default(),
            kinds: PhantomData,
        }
    }
}

/// Gives back the room of one pull of `holder`: the count goes down by one, and a count of zero is no entry.
fn release<Holder, Open>(open: &mut Open, holder: Holder)
where
    Holder: Copy,
    Open: Table<Holder, usize>,
{
    let Some(count) = open.get(&holder).copied() else {
        return;
    };
    let left = count.saturating_sub(1);
    if left == 0 {
        open.remove(&holder);
    } else {
        open.insert(holder, left);
    }
}

impl<Holder: Copy, Rest: Copy, Stamp: Copy, Pulls, Open>
    OutstandingPulls<Holder, Rest, Stamp, Pulls, Open>
where
    Pulls: Table<(Holder, Rest), Stamp>,
    Open: Table<Holder, usize>,
{
    /// [`OutstandingPulls::register`] for any key and stamp. `expired` says whether a pull that was asked at a stamp
    /// is past its time to live, and `total_cap` is the most pulls the table holds in all.
    pub(crate) fn register_with(
        &mut self,
        pull: (Holder, Rest),
        stamp: Stamp,
        limits: PullLimits,
        expired: impl Fn(&Stamp) -> bool,
    ) -> bool {
        let (holder, _) = pull;
        if self.pulls.get(&pull).is_some_and(&expired) {
            self.pulls.remove(&pull);
            release(&mut self.open, holder);
        }
        let open = self.open.get(&holder).copied().unwrap_or(0);
        if open >= limits.per_holder || self.pulls.len() >= limits.in_all {
            return false;
        }
        if self.pulls.insert(pull, stamp).is_none() {
            self.open.insert(holder, open + 1);
        }
        true
    }

    /// [`OutstandingPulls::take`] for any key and stamp.
    pub(crate) fn take_with(
        &mut self,
        pull: (Holder, Rest),
        expired: impl FnOnce(&Stamp) -> bool,
    ) -> bool {
        let Some(asked) = self.pulls.remove(&pull) else {
            return false;
        };
        release(&mut self.open, pull.0);
        !expired(&asked)
    }

    /// [`OutstandingPulls::expire`] for any key and stamp.
    pub(crate) fn expire_with(&mut self, expired: impl Fn(&Stamp) -> bool) {
        let open = &mut self.open;
        self.pulls.retain(|(holder, _), asked| {
            let live = !expired(asked);
            if !live {
                release(open, *holder);
            }
            live
        });
    }
}

#[cfg(kani)]
impl<Holder: Copy, Rest: Copy, Stamp: Copy, Pulls, Open>
    OutstandingPulls<Holder, Rest, Stamp, Pulls, Open>
where
    Pulls: Table<(Holder, Rest), Stamp>,
    Open: Table<Holder, usize>,
{
    /// The count of open pulls that the table keeps for `holder`, for the proofs.
    pub(super) fn open_of(&self, holder: Holder) -> usize {
        self.open.get(&holder).copied().unwrap_or(0)
    }

    /// Whether the entry of `holder` in the counts, if there is one, is above zero, for the proofs.
    pub(super) fn open_entry_is_positive(&self, holder: Holder) -> bool {
        self.open.get(&holder).is_none_or(|count| *count > 0)
    }

    /// Whether the pull is held, for the proofs.
    pub(super) fn holds(&self, pull: (Holder, Rest)) -> bool {
        self.pulls.get(&pull).is_some()
    }

    /// How many pulls are held, for the proofs.
    pub(super) fn len(&self) -> usize {
        self.pulls.len()
    }
}

/// How many pulls the table holds: for one holder, and in all.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PullLimits {
    /// The most open pulls of one holder.
    pub(crate) per_holder: usize,
    /// The most open pulls in all.
    pub(crate) in_all: usize,
}

impl OutstandingPulls {
    /// Records a pull of the slice of `author` on `channel`, asked of `holder` at `now`. A holder that already
    /// has `cap` open pulls gets no more: the pull is not recorded, and the function says so. The table also holds at
    /// most [`DIGEST_PULLS_OPEN`] pulls in all. An expired pull of the same pull (the same holder, channel and author)
    /// is dropped first, even when the cap then refuses the new pull, so the expired pull never takes room.
    pub(crate) fn register(
        &mut self,
        holder: EndpointId,
        channel: Channel,
        author: AuthorKey,
        now: Instant,
        cap: usize,
    ) -> bool {
        self.register_with(
            (holder, (channel, author)),
            now,
            PullLimits {
                per_holder: cap,
                in_all: DIGEST_PULLS_OPEN,
            },
            |asked| now.duration_since(*asked) >= DIGEST_PULL_TTL,
        )
    }

    /// Whether the pull of `author` on `channel` is open for `holder`, for the tests. It does not take the pull.
    #[cfg(test)]
    pub(crate) fn is_open(&self, holder: EndpointId, channel: Channel, author: AuthorKey) -> bool {
        self.pulls.contains_key(&(holder, (channel, author)))
    }

    /// Takes the pull of `author` on `channel` from `holder`, if it is still open at `now`.
    pub(crate) fn take(
        &mut self,
        holder: EndpointId,
        channel: Channel,
        author: AuthorKey,
        now: Instant,
    ) -> bool {
        self.take_with((holder, (channel, author)), |asked| {
            now.duration_since(*asked) >= DIGEST_PULL_TTL
        })
    }

    /// Drops the pulls that are older than [`DIGEST_PULL_TTL`] at `now`.
    pub(crate) fn expire(&mut self, now: Instant) {
        self.expire_with(|asked| now.duration_since(*asked) >= DIGEST_PULL_TTL);
    }
}

#[cfg(test)]
mod tests {
    use super::OutstandingPulls;
    use crate::testing;
    use habilis_network_protocol::{AuthorKey, Channel};
    use habilis_network_util::clock::Instant;
    use habilis_network_util::tuning::{DIGEST_PULL_TTL, DIGEST_PULLS_OPEN};

    fn key_of(index: usize) -> AuthorKey {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(
            &u64::try_from(index)
                .expect("an index fits 64 bits")
                .to_be_bytes(),
        );
        AuthorKey::from(bytes)
    }

    /// A pull that is taken gives its room back to the holder.
    #[test]
    fn a_taken_pull_gives_its_room_back() {
        let now = Instant::now();
        let holder = testing::endpoint_id(81);
        let mut pulls = OutstandingPulls::default();
        assert!(
            pulls.register(holder, Channel::State, key_of(1), now, 1),
            "the first pull is recorded"
        );
        assert!(
            !pulls.register(holder, Channel::State, key_of(2), now, 1),
            "the holder is at its cap"
        );
        assert!(
            pulls.take(holder, Channel::State, key_of(1), now),
            "the open pull is taken"
        );
        assert!(
            pulls.register(holder, Channel::State, key_of(2), now, 1),
            "the taken pull gave its room back"
        );
    }

    /// The open count of each holder equals its entries after registers, takes and expiries in turn.
    #[test]
    fn the_open_count_of_a_holder_matches_its_entries() {
        let now = Instant::now();
        let first = testing::endpoint_id(81);
        let second = testing::endpoint_id(82);
        let mut pulls = OutstandingPulls::default();
        pulls.register(first, Channel::State, key_of(1), now, 8);
        pulls.register(first, Channel::Meta, key_of(2), now, 8);
        pulls.register(second, Channel::State, key_of(3), now, 8);
        pulls.take(first, Channel::State, key_of(1), now);
        pulls.expire(now + DIGEST_PULL_TTL);
        pulls.register(first, Channel::State, key_of(4), now + DIGEST_PULL_TTL, 8);
        for holder in [first, second] {
            let entries = pulls
                .pulls
                .keys()
                .filter(|(held, _)| *held == holder)
                .count();
            assert_eq!(
                pulls.open.get(&holder).copied().unwrap_or(0),
                entries,
                "the open count of the holder matches its entries"
            );
        }
    }

    /// A key whose pull has expired is pulled again at once, and the expired pull takes no room.
    #[test]
    fn a_key_whose_pull_expired_is_pulled_again_at_once() {
        let now = Instant::now();
        let holder = testing::endpoint_id(81);
        let mut pulls = OutstandingPulls::default();
        assert!(
            pulls.register(holder, Channel::State, key_of(1), now, 1),
            "the first pull is recorded"
        );
        assert!(
            pulls.register(holder, Channel::State, key_of(1), now + DIGEST_PULL_TTL, 1),
            "a key whose pull expired gets a new pull, and the expired one takes no room"
        );
    }

    /// A pull that expires gives its room back to the holder.
    #[test]
    fn an_expired_pull_gives_its_room_back() {
        let now = Instant::now();
        let holder = testing::endpoint_id(81);
        let mut pulls = OutstandingPulls::default();
        assert!(
            pulls.register(holder, Channel::State, key_of(1), now, 1),
            "the first pull is recorded"
        );
        pulls.expire(now + DIGEST_PULL_TTL);
        assert!(
            pulls.register(holder, Channel::State, key_of(2), now + DIGEST_PULL_TTL, 1),
            "the expired pull gave its room back"
        );
    }

    /// The table holds at most `DIGEST_PULLS_OPEN` pulls in all, whichever holder they are for.
    #[test]
    fn the_table_holds_at_most_the_open_pulls_in_all() {
        let now = Instant::now();
        let holder = testing::endpoint_id(81);
        let mut pulls = OutstandingPulls::default();
        for index in 0..DIGEST_PULLS_OPEN {
            assert!(
                pulls.register(holder, Channel::State, key_of(index), now, usize::MAX),
                "a pull within the total is recorded"
            );
        }
        assert!(
            !pulls.register(
                holder,
                Channel::State,
                key_of(DIGEST_PULLS_OPEN),
                now,
                usize::MAX
            ),
            "a pull past the total is refused, whatever the holder cap"
        );
    }

    /// A holder that has its cap of open pulls gets no more; another holder still has its own cap.
    #[test]
    fn a_holder_at_its_cap_gets_no_more_pulls() {
        let now = Instant::now();
        let holder = testing::endpoint_id(81);
        let other = testing::endpoint_id(82);
        let mut pulls = OutstandingPulls::default();
        for seed in 0..3 {
            assert!(
                pulls.register(holder, Channel::State, AuthorKey::from([seed; 32]), now, 3),
                "a pull within the cap is recorded"
            );
        }
        assert!(
            !pulls.register(holder, Channel::State, AuthorKey::from([9; 32]), now, 3),
            "a holder at its cap gets no more pulls"
        );
        assert!(
            pulls.register(other, Channel::State, AuthorKey::from([9; 32]), now, 3),
            "another holder has its own cap"
        );
    }
}

#[cfg(kani)]
mod proofs;
