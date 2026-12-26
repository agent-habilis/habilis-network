//! Which knocks lead to a dial: a cooldown for each joiner, and 1 budget for all.

use iroh::EndpointId;

use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_BURST, DOOR_COOLDOWN, DOOR_REFILL};

/// The budget of the knocks of a node. It reads no clock: each call gets the time.
#[derive(Debug)]
pub(crate) struct KnockLimits {
    /// How many knocks may lead to a dial now.
    left: u32,
    /// Up to when the refill is counted.
    counted: Instant,
    /// The joiners in their cooldown, with the time of the knock that started it. The budget
    /// bounds how many enter in the time of a cooldown.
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

    /// Whether a knock of `joiner` at `now` leads to a dial. A refused knock costs nothing.
    pub(crate) fn admit(&mut self, joiner: EndpointId, now: Instant) -> bool {
        self.refill(now);
        self.recent
            .retain(|(_, since)| now.saturating_duration_since(*since) < DOOR_COOLDOWN);
        if self.left == 0 || self.recent.iter().any(|(id, _)| *id == joiner) {
            return false;
        }
        self.left -= 1;
        self.recent.push((joiner, now));
        true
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
    use crate::util::tuning::{DOOR_BURST, DOOR_COOLDOWN, DOOR_REFILL};

    fn joiner(seed: u32) -> EndpointId {
        let mut bytes = [0u8; 32];
        bytes[..4].copy_from_slice(&seed.to_le_bytes());
        SecretKey::from_bytes(&bytes).public()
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
}
