//! The cost of a link, from what the underlay measured on it.
//!
//! A link costs the floor of the node that advertises it, plus a measured part: the round trip of
//! the selected direct path of the underlay connection to the neighbor, in milliseconds, raised by
//! the loss on it as ETX does (`1 / (1 - loss)²`). A path cost is then about the round trip of the
//! route plus a small charge per hop. Every number is an integer, so that a browser and a native
//! node compute the same cost from the same reading.

use std::time::Duration;

use iroh::endpoint::PathId;
use n0_future::time::Instant;

use crate::link_metric::LinkMetric;

/// The floor of a link of a native node: the charge of one hop, as many milliseconds.
pub const NATIVE_LINK_FLOOR: u32 = 5;

/// The most that a link of a native node costs, floor included. A route has at most
/// `MAX_CELL_HOPS + 1` links, so a native route costs at most that many times this.
pub const NATIVE_LINK_MAX: u32 = 1_000;

/// What a browser adds to the floor of each link that leaves it: one browser hop in the middle of
/// a route costs more than the longest native route, so a route through a browser is taken only
/// when no native route exists. A proposal, not a measured number.
pub const BROWSER_LINK_FLOOR: u32 = 10_000;

/// The measured part of a link that has no reading yet, or whose reading is too old: a measured
/// link of a round trip under 100 ms is taken before it, and it is not ruled out.
pub(crate) const UNKNOWN_PART: u32 = 100;

/// The round trip is rounded up to a multiple of this many milliseconds, so that jitter under it
/// does not move the cost.
const RTT_QUANTUM_MS: u32 = 5;

/// The least change of an advertised cost: a fresh cost closer than this to the one that went out,
/// or than a fifth of it, is not advertised.
const HOLD_BAND: u32 = RTT_QUANTUM_MS;

/// The datagrams that a loss sample needs. Fewer, and one lost datagram of two would read as half
/// of them lost.
const LOSS_SAMPLE_FLOOR: u64 = 16;

/// The highest loss that the cost takes, in thousandths: 75 % raises the round trip sixteen times.
const LOSS_MAX_PERMILLE: u64 = 750;

/// How long a quiet link keeps its loss before the loss decays by a quarter.
const LOSS_DECAY_AFTER: Duration = Duration::from_secs(15);

/// One reading of the selected direct path of the underlay connection to a hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PathReading {
    /// The connection the reading is of (`Connection::stable_id`): a writer that dials again has
    /// a new connection, whose path ids and counters start again.
    pub(crate) connection: usize,
    /// The path the reading is of: the counters start again on another path.
    pub(crate) path: PathId,
    /// The smoothed round trip of the path.
    pub(crate) rtt: Duration,
    /// The datagrams sent on the path, since it opened.
    pub(crate) sent: u64,
    /// The packets lost on the path, since it opened.
    pub(crate) lost: u64,
}

/// What the readings of one hop say: its round trip, and its loss over the last samples.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LinkEstimate {
    connection: usize,
    path: PathId,
    rtt: Duration,
    /// The counters at the start of the current loss sample.
    sample_sent: u64,
    sample_lost: u64,
    sample_start: Instant,
    /// The loss, in thousandths, averaged over the samples (each new one weighs a quarter).
    loss_permille: u64,
    /// When the last reading came.
    read_at: Instant,
}

impl LinkEstimate {
    /// The estimate of a first reading: its round trip, and no loss yet.
    pub(crate) fn new(reading: PathReading, now: Instant) -> Self {
        Self {
            connection: reading.connection,
            path: reading.path,
            rtt: reading.rtt,
            sample_sent: reading.sent,
            sample_lost: reading.lost,
            sample_start: now,
            loss_permille: 0,
            read_at: now,
        }
    }

    /// Take a new reading. The round trip is the reading's. The loss takes a sample once enough
    /// datagrams went out since the last one; a quiet link decays its loss instead. A reading of
    /// another connection or path, or one whose counters went back, starts again.
    pub(crate) fn update(&mut self, reading: PathReading, now: Instant) {
        let other_path = (reading.connection, reading.path) != (self.connection, self.path);
        let went_back = reading.sent < self.sample_sent || reading.lost < self.sample_lost;
        if other_path || went_back {
            *self = Self::new(reading, now);
            return;
        }
        self.rtt = reading.rtt;
        self.read_at = now;
        let sent = reading.sent.saturating_sub(self.sample_sent);
        if sent >= LOSS_SAMPLE_FLOOR {
            let lost = reading.lost.saturating_sub(self.sample_lost);
            self.loss_permille = sampled_loss(self.loss_permille, sent, lost);
            self.restart_sample(reading, now);
        } else if now.saturating_duration_since(self.sample_start) >= LOSS_DECAY_AFTER {
            // The counters stay: a link with a trickle of traffic adds up to a sample over several
            // decays, and is not wiped back to no datagram every time.
            self.loss_permille = decayed_loss(self.loss_permille);
            self.sample_start = now;
        }
    }

    fn restart_sample(&mut self, reading: PathReading, now: Instant) {
        self.sample_sent = reading.sent;
        self.sample_lost = reading.lost;
        self.sample_start = now;
    }

    /// When the last reading came.
    pub(crate) fn read_at(&self) -> Instant {
        self.read_at
    }

    /// The measured part of the cost of the link: the round trip in milliseconds, rounded up to the
    /// quantum, raised by the loss, and capped so that a native link stays under
    /// [`NATIVE_LINK_MAX`].
    pub(crate) fn measured_part(&self) -> u32 {
        measured_part_of(self.rtt, self.loss_permille)
    }
}

/// The measured part for a round trip and a loss in thousandths.
fn measured_part_of(rtt: Duration, loss_permille: u64) -> u32 {
    raised_part(rounded_rtt_ms(rtt), loss_permille)
}

/// The round trip in milliseconds, at least one, rounded up to the quantum.
fn rounded_rtt_ms(rtt: Duration) -> u64 {
    let rtt_ms = u64::try_from(rtt.as_micros().div_ceil(1_000)).unwrap_or(u64::MAX);
    let quantum = u64::from(RTT_QUANTUM_MS);
    rtt_ms.max(1).div_ceil(quantum).saturating_mul(quantum)
}

/// The rounded round trip raised by the loss, capped. The loss is capped at [`LOSS_MAX_PERMILLE`], so the
/// divisor is at least 250 squared.
#[cfg_attr(kani, kani::ensures(|part: &u32| *part <= NATIVE_LINK_MAX - NATIVE_LINK_FLOOR))]
#[cfg_attr(kani, kani::ensures(|part: &u32| u64::from(*part) >= rounded_ms.min(u64::from(NATIVE_LINK_MAX - NATIVE_LINK_FLOOR))))]
fn raised_part(rounded_ms: u64, loss_permille: u64) -> u32 {
    let delivered = 1_000 - loss_permille.min(LOSS_MAX_PERMILLE);
    let raised = rounded_ms.saturating_mul(1_000_000) / (delivered * delivered);
    let cap = u64::from(NATIVE_LINK_MAX - NATIVE_LINK_FLOOR);
    u32::try_from(raised.min(cap)).unwrap_or(u32::MAX)
}

/// The loss after a sample of `sent` datagrams of which `lost` were lost. `sent` is not zero.
fn sampled_loss(previous: u64, sent: u64, lost: u64) -> u64 {
    let sample = (lost.saturating_mul(1_000) / sent).min(LOSS_MAX_PERMILLE);
    averaged_loss(previous, sample)
}

/// The average that takes `sample` with a weight of a quarter, rounded toward the sample so that the
/// average reaches it, whichever way it moves.
#[cfg_attr(kani, kani::requires(previous <= LOSS_MAX_PERMILLE && sample <= LOSS_MAX_PERMILLE))]
#[cfg_attr(kani, kani::ensures(|average: &u64| previous.min(sample) <= *average && *average <= previous.max(sample)))]
#[cfg_attr(kani, kani::ensures(|average: &u64| (*average == previous) == (sample == previous)))]
fn averaged_loss(previous: u64, sample: u64) -> u64 {
    let weighted = previous * 3 + sample;
    if sample >= previous {
        weighted.div_ceil(4)
    } else {
        weighted / 4
    }
}

/// The loss of a quiet link after one decay.
fn decayed_loss(loss_permille: u64) -> u64 {
    loss_permille * 3 / 4
}

/// The cost of a link: the floor of the node that advertises it, plus the measured part, or
/// [`UNKNOWN_PART`] when there is none.
#[cfg_attr(kani, kani::ensures(|cost: &u32| LinkMetric::new(*cost).is_usable()))]
#[cfg_attr(kani, kani::ensures(|cost: &u32| *cost >= floor.min(LinkMetric::INFINITE.get() - 1)))]
pub(crate) fn link_cost(floor: u32, measured: Option<u32>) -> u32 {
    // A finite floor stays a finite cost: the graph drops a link of the infinite cost.
    let finite_max = LinkMetric::INFINITE.get() - 1;
    floor
        .saturating_add(measured.unwrap_or(UNKNOWN_PART))
        .min(finite_max)
}

/// The cost to advertise: the one that went out, while `fresh` stays within the band of it, else
/// `fresh`. The band is the larger of [`HOLD_BAND`] and a fifth of the native part of the cost that
/// went out, the part above `floor` and a native floor: a browser's floor adds 10 000 to every cost,
/// and a fifth of that would hold its links at their first cost for ever. Every member then routes
/// over the same costs until one moves for real: the band is applied where the cost is made, never
/// in the route search, where a node-local stickiness could leave two nodes each routing through the
/// other.
pub(crate) fn held_cost(floor: u32, advertised: Option<u32>, fresh: u32) -> u32 {
    let extra_floor = floor.saturating_sub(NATIVE_LINK_FLOOR);
    match advertised {
        Some(advertised)
            if fresh.abs_diff(advertised)
                < HOLD_BAND.max(advertised.saturating_sub(extra_floor) / 5) =>
        {
            advertised
        }
        _ => fresh,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::endpoint::PathId;
    use n0_future::time::Instant;

    use super::{
        BROWSER_LINK_FLOOR, LinkEstimate, NATIVE_LINK_FLOOR, NATIVE_LINK_MAX, PathReading,
        UNKNOWN_PART, averaged_loss, decayed_loss, held_cost, link_cost, raised_part,
        rounded_rtt_ms,
    };
    use crate::cell::MAX_CELL_HOPS;

    fn reading(rtt_ms: u64, sent: u64, lost: u64) -> PathReading {
        PathReading {
            connection: 1,
            path: PathId::ZERO,
            rtt: Duration::from_millis(rtt_ms),
            sent,
            lost,
        }
    }

    /// The average takes a quarter of the sample and rounds toward it, up when it rises and down when it falls.
    #[test]
    fn the_average_moves_a_quarter_toward_the_sample_and_rounds_toward_it() {
        assert_eq!(averaged_loss(101, 200), 126, "rising: 503 / 4 rounds up");
        assert_eq!(averaged_loss(200, 101), 175, "falling: 701 / 4 rounds down");
        assert_eq!(averaged_loss(100, 100), 100, "a steady loss stays");
        assert_eq!(
            averaged_loss(0, 4),
            1,
            "a first small sample reaches the average"
        );
    }

    /// A quiet link keeps three quarters of its loss.
    #[test]
    fn a_decay_keeps_three_quarters_of_the_loss() {
        assert_eq!(decayed_loss(400), 300, "three quarters of 400");
        assert_eq!(decayed_loss(7), 5, "rounds down");
        assert_eq!(decayed_loss(0), 0, "no loss stays none");
    }

    /// A reading starts the estimate again when its counters went back, on either counter, or when it is of another connection or
    /// path, and not when they only stand still.
    #[test]
    fn a_reading_that_went_back_or_is_of_another_path_starts_again() {
        let now = Instant::now();
        let fresh = || {
            let mut estimate = LinkEstimate::new(reading(10, 20, 5), now);
            estimate.loss_permille = 500;
            estimate
        };

        let mut same = fresh();
        same.update(reading(10, 20, 5), now);
        assert_eq!(
            same.loss_permille, 500,
            "counters that stand still keep the loss"
        );

        let mut fewer_sent = fresh();
        fewer_sent.update(reading(10, 19, 5), now);
        assert_eq!(
            (fewer_sent.loss_permille, fewer_sent.sample_sent),
            (0, 19),
            "fewer datagrams sent"
        );

        let mut fewer_lost = fresh();
        fewer_lost.update(reading(10, 25, 4), now);
        assert_eq!(
            (fewer_lost.loss_permille, fewer_lost.sample_lost),
            (0, 4),
            "fewer packets lost"
        );

        let mut other_connection = fresh();
        let other = PathReading {
            connection: 2,
            ..reading(10, 25, 6)
        };
        other_connection.update(other, now);
        assert_eq!(
            (other_connection.loss_permille, other_connection.sample_sent),
            (0, 25),
            "another connection with higher counters"
        );
    }

    #[test]
    fn the_measured_part_is_the_round_trip_rounded_up_to_the_quantum() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        for (rtt, part) in [(0, 5), (1, 5), (5, 5), (6, 10), (42, 45), (180, 180)] {
            let estimate = LinkEstimate::new(reading(rtt, 0, 0), now);
            assert_eq!(estimate.measured_part(), part, "a round trip of {rtt} ms");
        }
        let loopback = PathReading {
            rtt: Duration::from_micros(120),
            ..reading(0, 0, 0)
        };
        assert_eq!(
            LinkEstimate::new(loopback, now).measured_part(),
            5,
            "a loopback round trip of 0.12 ms is one quantum"
        );
    }

    #[test]
    fn loss_raises_the_cost_as_etx_does_and_is_capped() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut estimate = LinkEstimate::new(reading(20, 0, 0), start);
        // Half of 100 datagrams lost, four samples in a row: the average climbs to 500 thousandths.
        for round in 1..=20 {
            estimate.update(reading(20, 100 * round, 50 * round), start);
        }
        let part = estimate.measured_part();
        assert!(
            (76..=80).contains(&part),
            "20 ms at about 50 % loss costs about four times: {part}"
        );
        for round in 21..=60 {
            estimate.update(reading(20, 100 * round, 100 * round), start);
        }
        assert_eq!(
            estimate.measured_part(),
            320,
            "the loss is capped at 75 %, sixteen times the round trip"
        );
        for round in 61..=120 {
            estimate.update(reading(20, 100 * round, 6_000), start);
        }
        assert_eq!(
            estimate.measured_part(),
            20,
            "a clean link brings the average back to no loss"
        );
    }

    #[test]
    fn a_loss_sample_needs_enough_datagrams_and_a_quiet_link_forgets_its_loss() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut estimate = LinkEstimate::new(reading(10, 0, 0), start);
        estimate.update(reading(10, 2, 1), start + Duration::from_secs(1));
        assert_eq!(
            estimate.measured_part(),
            10,
            "one lost datagram of two is no sample"
        );
        estimate.update(reading(10, 102, 51), start + Duration::from_secs(2));
        let lossy = estimate.measured_part();
        assert!(
            lossy > 10,
            "a full sample with loss raises the cost: {lossy}"
        );
        let mut quiet = start + Duration::from_secs(2);
        for _ in 0..20 {
            quiet += Duration::from_secs(16);
            estimate.update(reading(10, 102, 51), quiet);
        }
        assert_eq!(
            estimate.measured_part(),
            10,
            "a link that stayed quiet has forgotten its loss"
        );
    }

    /// A trickle of 10 datagrams per 15 s, all lost: the counters are kept across the decays, so
    /// the trickle adds up to a sample and the loss shows.
    #[test]
    fn a_trickle_under_the_sample_floor_still_adds_up_to_a_sample() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut estimate = LinkEstimate::new(reading(10, 0, 0), start);
        let mut at = start;
        for window in 1..=4 {
            at += Duration::from_secs(16);
            estimate.update(reading(10, 10 * window, 10 * window), at);
        }
        assert!(
            estimate.measured_part() > 10,
            "a lossy trickle raises the cost: {}",
            estimate.measured_part()
        );
    }

    /// A writer that dials again has a new connection, whose first path can have the same id and
    /// whose counters start again: the reading starts a new estimate, and the old counters do not
    /// hide the loss of the new connection.
    #[test]
    fn a_new_connection_starts_again_even_on_the_same_path_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut estimate = LinkEstimate::new(reading(10, 5_000, 0), start);
        let fresh = PathReading {
            connection: 2,
            ..reading(10, 0, 0)
        };
        estimate.update(fresh, start);
        estimate.update(
            PathReading {
                connection: 2,
                ..reading(10, 100, 100)
            },
            start,
        );
        assert!(
            estimate.measured_part() > 10,
            "the loss of the new connection shows: {}",
            estimate.measured_part()
        );
    }

    #[test]
    fn a_reading_of_another_path_starts_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut estimate = LinkEstimate::new(reading(10, 0, 0), start);
        estimate.update(reading(10, 100, 100), start);
        assert!(estimate.measured_part() > 10, "the first path is lossy");
        let other = PathReading {
            path: PathId::MAX,
            ..reading(30, 500, 0)
        };
        estimate.update(other, start);
        assert_eq!(
            estimate.measured_part(),
            30,
            "the new path has its own round trip and no loss"
        );
    }

    #[test]
    fn a_native_link_costs_at_most_the_native_max() {
        let _guard = ::habilis_network_test_tracing::init();
        let estimate = LinkEstimate::new(reading(60_000, 0, 0), Instant::now());
        assert_eq!(
            link_cost(NATIVE_LINK_FLOOR, Some(estimate.measured_part())),
            NATIVE_LINK_MAX,
            "a link of a minute's round trip is capped"
        );
        assert_eq!(
            link_cost(NATIVE_LINK_FLOOR, None),
            NATIVE_LINK_FLOOR + UNKNOWN_PART,
            "a link with no reading costs the unknown part"
        );
        assert_eq!(
            link_cost(u32::MAX - 1, None),
            u32::MAX - 1,
            "a finite floor near the top stays finite"
        );
    }

    /// Decision D5: a route through a browser costs more than any native route. A deliverable route
    /// has at most `MAX_CELL_HOPS + 1` links (the source, eight forwards, the destination), each at
    /// most `NATIVE_LINK_MAX`. A route through a browser has at least two links, one into it (a
    /// native floor) and one out of it (the browser floor). Whoever changes a constant sees this fail.
    #[test]
    fn a_route_through_a_browser_costs_more_than_any_native_route() {
        let _guard = ::habilis_network_test_tracing::init();
        let longest_native = (u64::from(MAX_CELL_HOPS) + 1) * u64::from(NATIVE_LINK_MAX);
        let cheapest_browser_hop = u64::from(link_cost(NATIVE_LINK_FLOOR, Some(0)))
            + u64::from(link_cost(BROWSER_LINK_FLOOR + NATIVE_LINK_FLOOR, Some(0)));
        assert!(
            cheapest_browser_hop > longest_native,
            "one browser hop ({cheapest_browser_hop}) must cost more than the longest native route ({longest_native})"
        );
    }

    #[test]
    fn an_advertised_cost_holds_inside_its_band() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            held_cost(NATIVE_LINK_FLOOR, None, 37),
            37,
            "nothing went out: the fresh cost"
        );
        assert_eq!(
            held_cost(NATIVE_LINK_FLOOR, Some(10), 14),
            10,
            "4 under the band of 5"
        );
        assert_eq!(
            held_cost(NATIVE_LINK_FLOOR, Some(10), 15),
            15,
            "5 is the band"
        );
        assert_eq!(
            held_cost(NATIVE_LINK_FLOOR, Some(200), 239),
            200,
            "inside a fifth of 200"
        );
        assert_eq!(
            held_cost(NATIVE_LINK_FLOOR, Some(200), 240),
            240,
            "a fifth of 200 is 40"
        );
        assert_eq!(
            held_cost(NATIVE_LINK_FLOOR, Some(200), 161),
            200,
            "the band holds both ways"
        );
    }

    /// A browser's floor does not widen its band: a browser link moves as a native one does, by the
    /// part of its cost above the floors.
    #[test]
    fn a_browser_link_moves_by_the_band_of_its_native_part() {
        let _guard = ::habilis_network_test_tracing::init();
        let floor = BROWSER_LINK_FLOOR + NATIVE_LINK_FLOOR;
        let first = link_cost(floor, None);
        assert_eq!(
            held_cost(floor, Some(first), link_cost(floor, Some(40))),
            floor + 40,
            "a measure of 40 against the unknown 100 leaves the band"
        );
        assert_eq!(
            held_cost(floor, Some(floor + 40), link_cost(floor, Some(44))),
            floor + 40,
            "a measure of 44 against 40 stays in it"
        );
    }

    /// Every round trip up to the cap and every loss up to the whole: a slower round trip or more loss never
    /// lowers the raised part. A harness cannot hold the two divisions, so the sweep is the proof.
    #[test]
    fn the_raised_part_never_drops_when_the_round_trip_or_the_loss_grows() {
        for loss in 0..=1_000_u64 {
            let mut previous = 0;
            for rounded in 0..=u64::from(NATIVE_LINK_MAX) {
                let part = raised_part(rounded, loss);
                assert!(part >= previous, "rounded {rounded} at loss {loss}");
                previous = part;
            }
        }
        for rounded in 0..=u64::from(NATIVE_LINK_MAX) {
            let mut previous = 0;
            for loss in 0..=1_000_u64 {
                let part = raised_part(rounded, loss);
                assert!(part >= previous, "loss {loss} at rounded {rounded}");
                previous = part;
            }
        }
    }

    /// A slower round trip never rounds to less, across the millisecond steps and the nanoseconds of one.
    #[test]
    fn the_rounded_round_trip_never_drops_when_the_round_trip_grows() {
        let mut previous = 0;
        for micros in 0..=1_000_000_u64 {
            let rounded = rounded_rtt_ms(Duration::from_micros(micros));
            assert!(rounded >= previous, "{micros} us");
            previous = rounded;
        }
    }
}

#[cfg(kani)]
mod proofs;
