//! When a member that read the public rendezvous as free may claim it.
//!
//! Two members can read the rendezvous free in the same instant, and an old holder that is still
//! closing can look like nobody. Three rules keep the claims apart:
//!
//! - A new holder ends every claim that is under way, also one whose probe is still out.
//! - A refused dial is not "nobody": it counts as free only once refusals went on for longer than
//!   a beacon takes to close.
//! - The members take turns: the lowest id claims at once, and each next one waits a step longer.
//!   Nobody waits for another member, so one that never claims costs the wait and no more.

use std::time::Duration;

use crate::beacon::ClaimEpoch;
use crate::util::clock::{Instant, SystemTime};
use crate::util::moment::Moment;
use crate::util::tuning::{
    CLAIM_TURN_RANKS, CLAIM_TURN_STEP, REFUSED_LONG_ENOUGH, REFUSED_LONGEST_GAP, REFUSED_PROBE_WAIT,
};

/// How long a member waits before it claims, when `lower` live members have a lower id than its
/// own. The members past the last turn share it, so each adds its own `spread`, up to one step.
pub(crate) fn turn_wait(lower: usize, spread: Duration) -> Duration {
    let turn = u32::try_from(lower).map_or(CLAIM_TURN_RANKS, |lower| lower.min(CLAIM_TURN_RANKS));
    let wait = CLAIM_TURN_STEP * turn;
    if turn < CLAIM_TURN_RANKS {
        wait
    } else {
        wait + spread.min(CLAIM_TURN_STEP)
    }
}

/// What a refused dial says, with the refusals before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Something may still be closing there: probe again.
    TooEarly,
    /// The refusals went on for longer than a beacon takes to close.
    LongEnough,
}

/// What of a takeover is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Due {
    /// The probe that follows a refused one.
    Probe,
    /// The turn of this member to claim.
    Turn,
}

/// What a new holder ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    /// A claim that waited for its turn.
    Turn,
    /// No turn. A probe can still be out.
    NoTurn,
}

/// The refused dials of one row. A free reading between two of them does not end the row: the two
/// answers in turn would else never lead to a claim.
#[derive(Debug, Clone, Copy)]
struct Refusals<Time> {
    /// The first one.
    since: Time,
    /// The last one.
    last: Time,
}

/// The turn of this member to claim.
#[derive(Debug, Clone, Copy)]
struct Turn<Time> {
    /// The member claims then.
    at: Time,
    /// The wall clock when the wait began. The other clock can stand still while the host sleeps.
    began: SystemTime,
    /// The length of the wait.
    wait: Duration,
}

impl<Time> Turn<Time> {
    /// Whether the process slept through the wait: the readings behind the claim are too old then.
    /// A wall clock that was set forward and a loop that runs late look the same. Both are
    /// harmless: the member probes again and claims later.
    fn slept(&self, wall: SystemTime) -> bool {
        let passed = wall.duration_since(self.began).unwrap_or_default();
        passed > self.wait + CLAIM_TURN_STEP
    }
}

/// The claim that this member works towards, if any.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Takeover<Time = Instant> {
    /// The refused dials so far.
    refusals: Option<Refusals<Time>>,
    /// No probe starts before this instant, and one is due at it.
    next_probe: Option<Time>,
    /// The turn of this member: it claims then, if nothing ended the claim.
    turn: Option<Turn<Time>>,
    /// A holder came, and the loop has not read yet what it ended.
    holder_came: Option<Ended>,
    /// The arbitration that a reading must belong to. It moves on with each reset.
    epoch: ClaimEpoch,
}

impl<Time> Default for Takeover<Time> {
    fn default() -> Self {
        Self {
            refusals: None,
            next_probe: None,
            turn: None,
            holder_came: None,
            epoch: ClaimEpoch::default(),
        }
    }
}

impl<Time: Moment> Takeover<Time> {
    /// A probe was refused at `now`. A refusal long after the last one starts a new row.
    pub(crate) fn note_refusal(&mut self, now: Time) -> Refusal {
        let since = self
            .refusals
            .filter(|row| now.since(row.last) <= REFUSED_LONGEST_GAP)
            .map_or(now, |row| row.since);
        self.refusals = Some(Refusals { since, last: now });
        if now.since(since) >= REFUSED_LONG_ENOUGH {
            self.end_refusals();
            Refusal::LongEnough
        } else {
            Refusal::TooEarly
        }
    }

    /// A probe found a holder, or the readings led to a claim.
    pub(crate) fn end_refusals(&mut self) {
        self.refusals = None;
        self.next_probe = None;
    }

    /// Whether no probe may start now: the one after a refusal has its own time, and a member that
    /// waits for its turn has read enough.
    pub(crate) fn holds_probe(&self) -> bool {
        self.next_probe.is_some() || self.turn.is_some()
    }

    /// When the loop must look again. While no probe may start ([`Self::holds_probe`]), this always
    /// says when that ends, so a takeover never stalls.
    pub(crate) fn due_at(&self) -> Option<Time> {
        self.turn.map(|turn| turn.at).or(self.next_probe)
    }

    /// The arbitration was reopened or settled: nothing read before counts, and the answer of a
    /// probe that is out does not count either.
    pub(crate) fn reset(&mut self) {
        self.end_refusals();
        self.turn = None;
        self.epoch = self.epoch.following();
    }

    /// The epoch of a probe that starts now.
    pub(crate) fn epoch(&self) -> ClaimEpoch {
        self.epoch
    }

    /// Whether the answer of a probe that started in `epoch` still counts.
    pub(crate) fn counts(&self, epoch: ClaimEpoch) -> bool {
        self.epoch == epoch
    }

    /// Another member holds the rendezvous now.
    pub(crate) fn holder_came(&mut self) {
        let turn_ended = self.turn.is_some() || self.holder_came == Some(Ended::Turn);
        self.holder_came = Some(if turn_ended {
            Ended::Turn
        } else {
            Ended::NoTurn
        });
        self.reset();
    }

    /// The note of a holder that came since the last call.
    pub(crate) fn take_holder_came(&mut self) -> Option<Ended> {
        self.holder_came.take()
    }
}

impl Takeover {
    /// The next probe starts one wait after `now`.
    pub(crate) fn probe_again_after(&mut self, now: Instant) {
        self.next_probe = Some(now + REFUSED_PROBE_WAIT);
    }

    /// Claim one `wait` after `now`, unless something ends the claim before. `wall` is the same
    /// moment on the wall clock.
    pub(crate) fn wait_for_turn(&mut self, now: Instant, wall: SystemTime, wait: Duration) {
        self.turn = Some(Turn {
            at: now + wait,
            began: wall,
            wait,
        });
    }

    /// Take what is due at `now`, which is `wall` on the wall clock. A turn that the process slept
    /// through is dropped: the next heal tick probes again.
    pub(crate) fn take_due(&mut self, now: Instant, wall: SystemTime) -> Option<Due> {
        if let Some(turn) = self.turn.filter(|turn| turn.at <= now) {
            self.turn = None;
            if turn.slept(wall) {
                tracing::debug!(target: "habilis_network::beacon", "slept through the turn to claim: dropped");
                return None;
            }
            return Some(Due::Turn);
        }
        if self.next_probe.is_some_and(|at| at <= now) {
            self.next_probe = None;
            return Some(Due::Probe);
        }
        None
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::daemon::claim_gate::{ClaimGate, Probe, Reading};

    use super::{Due, Ended, Refusal, Takeover, turn_wait};
    use crate::util::clock::{Instant, SystemTime};
    use crate::util::tuning::{
        CLAIM_TURN_STEP, REFUSED_LONG_ENOUGH, REFUSED_LONGEST_GAP, REFUSED_PROBE_WAIT,
    };

    #[test]
    fn each_next_member_waits_a_step_longer_and_the_lowest_does_not_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let spread = Duration::from_millis(700);
        let waits: Vec<u128> = [0, 1, 2, 3, 40]
            .into_iter()
            .map(|lower| turn_wait(lower, spread).as_millis())
            .collect();
        assert_eq!(
            waits,
            vec![0, 2000, 4000, 6700, 6700],
            "the turns are 2 s apart, and the last one is spread"
        );
    }

    #[test]
    fn quick_refusals_are_not_enough_and_long_ones_are() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut takeover = Takeover::default();
        for tenth in 0..10 {
            assert_eq!(
                takeover.note_refusal(start + Duration::from_millis(100 * tenth)),
                Refusal::TooEarly,
                "a holder that closes refuses many times in a second"
            );
        }
        assert_eq!(
            takeover.note_refusal(start + REFUSED_LONG_ENOUGH),
            Refusal::LongEnough,
            "no beacon takes that long to close"
        );
    }

    #[test]
    fn a_holder_starts_the_refusals_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut takeover = Takeover::default();
        takeover.note_refusal(start);
        takeover.end_refusals();
        assert_eq!(
            takeover.note_refusal(start + REFUSED_LONG_ENOUGH),
            Refusal::TooEarly,
            "the row starts at this refusal"
        );
    }

    /// A refusal drops the free reading before it, so refusals and free readings in turn never give
    /// two free readings. The refusals go on through them.
    #[test]
    fn refusals_with_free_readings_between_them_still_lead_to_a_claim() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut takeover = Takeover::default();
        let mut kept = Reading::NoneKept;
        let mut claimed_after = None;
        for second in 0..20 {
            let now = start + Duration::from_secs(second);
            let probe = if second % 2 == 1 {
                Probe::ReadFree
            } else if takeover.note_refusal(now) == Refusal::LongEnough {
                Probe::RefusedLongEnough
            } else {
                Probe::Refused
            };
            let gate = ClaimGate::after(probe, kept);
            kept = gate.reading_after();
            if gate == ClaimGate::Claim {
                claimed_after = Some(second);
                break;
            }
        }
        assert_eq!(claimed_after, Some(6), "the first refusal past 5 s claims");
    }

    #[test]
    fn a_refusal_long_after_the_last_one_starts_a_new_row() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut takeover = Takeover::default();
        takeover.note_refusal(start);
        let later = start + REFUSED_LONGEST_GAP + Duration::from_secs(1);
        assert_eq!(
            takeover.note_refusal(later),
            Refusal::TooEarly,
            "one fresh refusal is no row"
        );
    }

    /// The process slept through the wait, so the readings are from before the sleep. The clock of
    /// the timers can stand still while the host sleeps: only the wall clock shows it.
    #[test]
    fn a_turn_that_the_process_slept_through_claims_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, wall) = (Instant::now(), SystemTime::now());
        let wait = CLAIM_TURN_STEP;

        let mut awake = Takeover::default();
        awake.wait_for_turn(start, wall, wait);
        assert_eq!(
            awake.take_due(start + wait, wall + wait),
            Some(Due::Turn),
            "the turn of a member that was awake"
        );

        let mut slept = Takeover::default();
        slept.wait_for_turn(start, wall, wait);
        let woke = wall + Duration::from_hours(1);
        assert_eq!(slept.take_due(start + wait, woke), None, "it slept");
        assert!(!slept.holds_probe(), "the next tick probes again");
    }

    #[test]
    fn the_probe_after_a_refusal_has_its_own_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut takeover = Takeover::default();
        takeover.probe_again_after(start);
        assert!(takeover.holds_probe(), "no tick starts one before");
        let wall = SystemTime::now();
        assert_eq!(takeover.take_due(start, wall), None, "it is not due yet");
        assert_eq!(
            takeover.take_due(start + REFUSED_PROBE_WAIT, wall),
            Some(Due::Probe),
            "it is due after the wait"
        );
        assert!(!takeover.holds_probe(), "the probe may start");
    }

    /// The answer of a probe counts only if nothing reset the arbitration since the probe started.
    #[test]
    fn only_a_probe_that_started_after_the_last_reset_counts() {
        let _guard = ::habilis_network_test_tracing::init();
        let resets: [fn(&mut Takeover); 2] = [Takeover::reset, Takeover::holder_came];
        for reset in resets {
            let mut takeover = Takeover::default();
            let before = takeover.epoch();
            assert!(takeover.counts(before), "nothing was reset");

            reset(&mut takeover);

            assert!(!takeover.counts(before), "the probe started before");
            let after = takeover.epoch();
            assert!(takeover.counts(after), "the probe started after");

            let (now, wall) = (Instant::now(), SystemTime::now());
            takeover.probe_again_after(now);
            takeover.wait_for_turn(now, wall, Duration::ZERO);
            takeover.take_due(now, wall);
            assert!(takeover.counts(after), "a step that resets nothing");
        }
    }

    #[test]
    fn a_holder_that_comes_ends_the_turn() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut takeover = Takeover::default();
        let wall = SystemTime::now();
        takeover.wait_for_turn(start, wall, Duration::ZERO);
        takeover.holder_came();
        assert_eq!(takeover.take_due(start, wall), None, "the turn is gone");
        assert_eq!(
            takeover.take_holder_came(),
            Some(Ended::Turn),
            "the loop learns that a turn ended"
        );
        assert_eq!(takeover.take_holder_came(), None, "once");
    }
}
