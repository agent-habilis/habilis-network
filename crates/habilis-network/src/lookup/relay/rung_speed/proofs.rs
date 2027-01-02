//! Kani proofs of the order of the rungs, with the real sort over three rungs.

use std::time::Duration;

use crate::lookup::relay::rung_speed::{self, RungSpeed};

/// What the probe of one rung read.
#[derive(Clone, Copy)]
struct Probe {
    tunnel: bool,
    /// The time in whole milliseconds, and the same time as the code reads it.
    took: Option<(u32, Duration)>,
}

impl Probe {
    /// Any probe under one second in steps of 10 ms, and one with no answer. Both limits of a move, a third and 50 ms,
    /// are exact in these steps. `Duration::from_millis` divides, and a division of a free value is slow to solve.
    fn any() -> Self {
        let is_answered: bool = kani::any();
        let steps: u8 = kani::any_where(|steps: &u8| *steps < 100);
        let millis = u32::from(steps) * 10;
        let took = Duration::new(0, millis * 1_000_000);
        Self {
            tunnel: kani::any(),
            took: is_answered.then_some((millis, took)),
        }
    }

    /// The time of the probe in whole milliseconds.
    fn millis(self) -> Option<u32> {
        self.took.map(|(millis, _)| millis)
    }

    /// The speed of the rung `rung` with this probe.
    fn speed(self, rung: usize) -> RungSpeed<usize> {
        RungSpeed {
            rung,
            tunnel: self.tunnel,
            took: self.took.map(|(_, took)| took),
        }
    }

    /// The class of the rung: zero for a direct one that answered, one for a tunnel, two for a silent one.
    fn class(self) -> u8 {
        match self.millis() {
            None => 2,
            Some(_) => u8::from(self.tunnel),
        }
    }

    /// Whether this rung is faster than `home` by a third and by 50 ms.
    fn is_worth_a_move_from(self, home: Self) -> bool {
        match (self.millis(), home.millis()) {
            (Some(then), Some(now)) => then * 3 <= now * 2 && then + 50 <= now,
            _ => false,
        }
    }
}

/// Every rung is in the order once. A silent rung never comes before one that answered, and a tunnel never before a
/// direct rung, whatever the home is. In one class the faster rung comes first, and equal rungs keep the order of the
/// list. Only the home can come before a faster rung, and it does so exactly when that rung is not clearly faster.
/// Out of its range: a home that is not in the list, and a list that holds a rung twice.
#[kani::proof]
#[kani::unwind(5)]
fn the_order_puts_a_better_class_first_and_keeps_a_home_that_is_fast_enough() {
    let probes = [Probe::any(), Probe::any(), Probe::any()];
    let speeds = [probes[0].speed(0), probes[1].speed(1), probes[2].speed(2)];
    let home: usize = kani::any_where(|rung: &usize| *rung < 3);

    let order = rung_speed::by_speed(&speeds, &home);

    assert_eq!(order.len(), 3, "no rung is lost, and none is added");
    let (first, second, third) = (order[0], order[1], order[2]);
    assert!(
        first != second && second != third && first != third,
        "a rung is in the order once"
    );
    for (left, right) in [(first, second), (second, third)] {
        let (better, worse) = (probes[left], probes[right]);
        assert!(
            better.class() <= worse.class(),
            "direct rungs come first, then the tunnels, then the silent rungs"
        );
        let is_sorted = (better.millis(), left) < (worse.millis(), right);
        let is_kept_home = left == first && left == home && !worse.is_worth_a_move_from(better);
        assert!(
            better.class() != worse.class() || is_sorted || is_kept_home,
            "in one class the faster rung comes first, except for a home that is fast enough"
        );
    }
    if first != home && probes[first].class() == probes[home].class() && probes[home].class() != 2 {
        assert!(
            probes[first].is_worth_a_move_from(probes[home]),
            "a home gives way in its class only to a clearly faster rung"
        );
    }

    kani::cover!(
        first == home
            && probes[second].class() < 2
            && probes[second].millis() < probes[first].millis(),
        "a home that stays before a faster rung"
    );
    kani::cover!(
        first != home && probes[home].class() == probes[first].class() && probes[home].class() < 2,
        "a home that gives way in its class"
    );
    kani::cover!(
        probes[first].class() == 0 && probes[second].class() == 1 && probes[third].class() == 2,
        "a rung of each class"
    );
    kani::cover!(probes[first].class() == 2, "no rung answered");
}
