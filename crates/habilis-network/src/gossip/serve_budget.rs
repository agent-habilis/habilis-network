//! How many slice answers this node sends in a window, per endpoint and in all.

use std::collections::HashMap;
use std::marker::PhantomData;

use habilis_network_protocol::Channel;
use habilis_network_util::clock::Instant;
use habilis_network_util::tuning::{
    DIGEST_SERVE_WINDOW, DIGEST_SERVES_GLOBAL, DIGEST_SERVES_PER_WINDOW,
};
use iroh::EndpointId;

use crate::util::table::Table;

/// The answers that this node gives to slice pulls and page requests in one window.
///
/// A pull and a page request both count. The count is per endpoint, the connection that the answer
/// goes to. The endpoint is proven by TLS, and a signing key costs nothing to make, so a key would let
/// one peer take every answer of a window. A request over the budget gets no answer, and the asker asks
/// again at its next tick.
///
/// The slot of a count, the stamp of the window and the table are parameters (the defaults are the real ones), so
/// that a proof runs the same code on small integers and an array.
#[derive(Debug)]
pub(crate) struct ServeBudget<
    Slot = (EndpointId, Channel),
    Stamp = Instant,
    Counts = HashMap<(EndpointId, Channel), usize>,
> {
    /// When the current window began. `None` before the first answer.
    window_start: Option<Stamp>,
    /// The answers in this window, in all.
    global: usize,
    /// The answers in this window, per endpoint and channel.
    per_endpoint: Counts,
    kinds: PhantomData<Slot>,
}

impl<Slot, Stamp, Counts: Default> Default for ServeBudget<Slot, Stamp, Counts> {
    fn default() -> Self {
        Self {
            window_start: None,
            global: 0,
            per_endpoint: Counts::default(),
            kinds: PhantomData,
        }
    }
}

/// How many answers a window holds: for one endpoint on one channel, and in all.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ServeLimits {
    /// The most answers for one endpoint on one channel.
    pub(crate) per_slot: usize,
    /// The most answers in all.
    pub(crate) in_all: usize,
}

impl<Slot, Stamp, Counts> ServeBudget<Slot, Stamp, Counts>
where
    Slot: Copy,
    Stamp: Copy,
    Counts: Table<Slot, usize>,
{
    /// [`ServeBudget::admit`] for any slot and stamp. `window_over` says whether a window that began at a stamp has
    /// ended.
    pub(crate) fn admit_with(
        &mut self,
        slot: Slot,
        stamp: Stamp,
        limits: ServeLimits,
        window_over: impl FnOnce(Stamp) -> bool,
    ) -> bool {
        if self.window_start.is_none_or(window_over) {
            self.window_start = Some(stamp);
            self.global = 0;
            self.per_endpoint.clear();
        }
        if self.global >= limits.in_all {
            return false;
        }
        match self.per_endpoint.get_mut(&slot) {
            Some(spent) if *spent >= limits.per_slot => return false,
            Some(spent) => *spent += 1,
            None if limits.per_slot == 0 => return false,
            None => {
                self.per_endpoint.insert(slot, 1);
            }
        }
        self.global += 1;
        true
    }
}

impl ServeBudget {
    /// Spends one answer for `endpoint` on `channel` at `now`, if the window has room for it.
    pub(crate) fn admit(&mut self, endpoint: EndpointId, channel: Channel, now: Instant) -> bool {
        self.admit_with(
            (endpoint, channel),
            now,
            ServeLimits {
                per_slot: DIGEST_SERVES_PER_WINDOW,
                in_all: DIGEST_SERVES_GLOBAL,
            },
            |start| now.duration_since(start) >= DIGEST_SERVE_WINDOW,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::ServeBudget;
    use crate::testing;
    use habilis_network_protocol::Channel;
    use habilis_network_util::clock::Instant;
    use habilis_network_util::tuning::DIGEST_SERVE_WINDOW;

    /// The ninth pull of one endpoint on one channel in a window is refused, and another channel still has room.
    #[test]
    fn the_ninth_pull_in_a_window_is_refused() {
        let now = Instant::now();
        let mut budget = ServeBudget::default();
        for _ in 0..8 {
            assert!(
                budget.admit(testing::endpoint_id(1), Channel::State, now),
                "the first 8 pulls are answered"
            );
        }
        assert!(
            !budget.admit(testing::endpoint_id(1), Channel::State, now),
            "the ninth pull is refused"
        );
        assert!(
            budget.admit(testing::endpoint_id(1), Channel::Meta, now),
            "another channel has its own room"
        );
    }

    /// The 33rd answer in a window is refused, whichever endpoint asks for it.
    #[test]
    fn the_global_cap_refuses_the_33rd() {
        let now = Instant::now();
        let mut budget = ServeBudget::default();
        for seed in 1..=32 {
            assert!(
                budget.admit(testing::endpoint_id(seed), Channel::State, now),
                "answer {seed} is within the cap"
            );
        }
        assert!(
            !budget.admit(testing::endpoint_id(33), Channel::State, now),
            "the 33rd answer is refused"
        );
    }

    /// One endpoint that uses its own room does not take the room of another endpoint.
    #[test]
    fn one_endpoint_does_not_use_up_the_room_of_another() {
        let now = Instant::now();
        let mut budget = ServeBudget::default();
        for _ in 0..8 {
            budget.admit(testing::endpoint_id(1), Channel::State, now);
        }
        for _ in 0..8 {
            assert!(
                budget.admit(testing::endpoint_id(2), Channel::State, now),
                "a second endpoint has its own 8 answers"
            );
        }
    }

    /// A new window restores the room of the old one.
    #[test]
    fn a_new_window_restores_the_room() {
        let now = Instant::now();
        let mut budget = ServeBudget::default();
        for _ in 0..8 {
            budget.admit(testing::endpoint_id(1), Channel::State, now);
        }
        assert!(
            !budget.admit(testing::endpoint_id(1), Channel::State, now),
            "the window is full"
        );
        let later = now + DIGEST_SERVE_WINDOW;
        assert!(
            budget.admit(testing::endpoint_id(1), Channel::State, later),
            "the next window has room"
        );
    }
}

#[cfg(kani)]
mod proofs;
