//! Which knocks lead to a dial: a cooldown for each joiner, and 1 budget for all.

use iroh::EndpointId;

use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_BURST, DOOR_COOLDOWN, DOOR_COOLDOWN_SLOTS, DOOR_REFILL};

/// The budget of the knocks of a node. It reads no clock: each call gets the time.
#[derive(Debug)]
pub(crate) struct KnockLimits {
    /// How many knocks may lead to a dial now.
    left: u32,
    /// Up to when the refill is counted.
    counted: Instant,
    /// The joiners in their cooldown, the oldest first, with the time of the knock that started
    /// it. At most [`DOOR_COOLDOWN_SLOTS`].
    recent: Vec<(EndpointId, Instant)>,
}

impl KnockLimits {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            left: DOOR_BURST,
            counted: now,
            recent: Vec::new(),
        }
    }

    /// Whether a knock of `joiner` at `now` leads to a dial. A refused knock costs nothing and
    /// starts no cooldown, so the next knock of that joiner can still pass.
    pub(crate) fn admit(&mut self, joiner: EndpointId, now: Instant) -> bool {
        self.recent
            .retain(|(_, since)| now.saturating_duration_since(*since) < DOOR_COOLDOWN);
        // The cooldown comes first: a repeat takes nothing from the budget.
        if self.recent.iter().any(|(id, _)| *id == joiner) {
            return false;
        }
        self.refill(now);
        if self.left == 0 {
            return false;
        }
        self.left -= 1;
        if self.recent.len() >= DOOR_COOLDOWN_SLOTS {
            self.recent.remove(0);
        }
        self.recent.push((joiner, now));
        true
    }

    /// The knock of `joiner` led to no dial: end its cooldown, and give its place in the budget
    /// back.
    pub(crate) fn give_back(&mut self, joiner: EndpointId) {
        let before = self.recent.len();
        self.recent.retain(|(id, _)| *id != joiner);
        if self.recent.len() < before {
            self.left = (self.left + 1).min(DOOR_BURST);
        }
    }

    fn refill(&mut self, now: Instant) {
        while self.left < DOOR_BURST && now.saturating_duration_since(self.counted) >= DOOR_REFILL {
            self.left += 1;
            self.counted += DOOR_REFILL;
        }
        // A full budget saves no time up.
        if self.left == DOOR_BURST {
            self.counted = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::{EndpointId, SecretKey};

    use super::KnockLimits;
    use crate::util::clock::Instant;
    use crate::util::tuning::{DOOR_BURST, DOOR_COOLDOWN, DOOR_COOLDOWN_SLOTS, DOOR_REFILL};

    fn joiner(seed: u32) -> EndpointId {
        let mut bytes = [0u8; 32];
        bytes[..4].copy_from_slice(&seed.to_le_bytes());
        SecretKey::from_bytes(&bytes).public()
    }

    #[test]
    fn a_cooldown_that_is_given_back_lets_the_joiner_knock_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);
        assert!(limits.admit(joiner(1), start), "the first knock");

        limits.give_back(joiner(1));

        assert!(limits.admit(joiner(1), start), "no cooldown is left");
    }

    #[test]
    fn a_knock_that_is_given_back_takes_nothing_from_the_budget() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);

        for _ in 0..DOOR_BURST * 3 {
            assert!(limits.admit(joiner(0), start), "it knocks again");
            limits.give_back(joiner(0));
        }
        // Given back twice, or never taken, adds nothing.
        limits.give_back(joiner(0));
        limits.give_back(joiner(1));

        let admitted = (1..=DOOR_BURST * 2)
            .filter(|seed| limits.admit(joiner(*seed), start))
            .count();
        assert_eq!(
            u32::try_from(admitted).expect("at most 16"),
            DOOR_BURST,
            "the whole budget is left, and no more"
        );
    }

    #[test]
    fn a_joiner_waits_out_its_cooldown() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);

        assert!(limits.admit(joiner(1), start), "the first knock");
        let early = start
            + DOOR_COOLDOWN
                .checked_sub(Duration::from_millis(1))
                .expect("a cooldown over 1 ms");
        assert!(!limits.admit(joiner(1), early), "inside the cooldown");
        assert!(limits.admit(joiner(2), early), "another joiner");
        assert!(
            limits.admit(joiner(1), start + DOOR_COOLDOWN),
            "after the cooldown"
        );
    }

    #[test]
    fn a_burst_spends_the_budget_and_it_comes_back_1_at_a_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);

        for seed in 0..DOOR_BURST {
            assert!(
                limits.admit(joiner(seed), start),
                "knock {seed} of the burst"
            );
        }
        assert!(!limits.admit(joiner(100), start), "the budget is spent");
        let next = start + DOOR_REFILL;
        assert!(limits.admit(joiner(100), next), "1 came back");
        assert!(!limits.admit(joiner(101), next), "and 1 only");
    }

    #[test]
    fn a_long_quiet_saves_no_more_than_the_burst() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);
        let later = start + Duration::from_secs(600);

        let admitted = (0..DOOR_BURST * 2)
            .filter(|seed| limits.admit(joiner(*seed), later))
            .count();

        assert_eq!(
            u32::try_from(admitted).expect("at most 16"),
            DOOR_BURST,
            "the burst and no more"
        );
    }

    #[test]
    fn a_knock_that_the_empty_budget_drops_starts_no_cooldown() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);
        for seed in 0..DOOR_BURST {
            assert!(
                limits.admit(joiner(seed), start),
                "knock {seed} of the burst"
            );
        }

        assert!(!limits.admit(joiner(100), start), "the budget is spent");

        assert!(
            limits.admit(joiner(100), start + DOOR_REFILL),
            "it passes as soon as 1 came back"
        );
    }

    #[test]
    fn repeats_in_a_cooldown_take_nothing_from_the_budget() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);
        assert!(limits.admit(joiner(0), start), "the first knock");

        for _ in 0..DOOR_BURST * 3 {
            assert!(!limits.admit(joiner(0), start), "a repeat");
        }

        for seed in 1..DOOR_BURST {
            assert!(
                limits.admit(joiner(seed), start),
                "knock {seed} still has room"
            );
        }
    }

    #[test]
    fn the_cooldown_table_drops_the_expired_and_holds_no_more_than_its_slots() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut limits = KnockLimits::new(start);
        // The budget alone lets in fewer than the slots, so the table is filled by hand.
        limits.recent = (0..u32::try_from(DOOR_COOLDOWN_SLOTS).expect("a small cap"))
            .map(|seed| (joiner(seed), start))
            .collect();

        assert!(limits.admit(joiner(100), start), "a new joiner");
        assert_eq!(limits.recent.len(), DOOR_COOLDOWN_SLOTS, "the cap holds");
        assert!(
            limits.recent.iter().all(|(id, _)| *id != joiner(0)),
            "the oldest went"
        );

        assert!(limits.admit(joiner(101), start + DOOR_COOLDOWN), "later");
        assert_eq!(limits.recent.len(), 1, "the expired ones went");
    }
}
