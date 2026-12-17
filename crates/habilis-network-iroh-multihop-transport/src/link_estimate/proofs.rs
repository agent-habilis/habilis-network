//! Kani proofs of the cost of a link: the integer math has no overflow and no division by zero, and the
//! costs keep the order that the routes rely on.

use std::time::Duration;

use crate::cell::MAX_CELL_HOPS;
use crate::link_estimate;
use crate::link_metric::LinkMetric;

/// Any round trip: whole seconds up to `u64::MAX` and the nanoseconds of a valid `Duration`.
fn any_duration() -> Duration {
    let seconds: u64 = kani::any();
    let nanoseconds: u32 = kani::any();
    kani::assume(nanoseconds < 1_000_000_000);
    Duration::new(seconds, nanoseconds)
}

/// The measured part of any round trip under any loss stays between one quantum and the native cap.
#[kani::proof]
fn the_measured_part_is_bounded_for_every_reading() {
    let rtt = any_duration();
    let loss: u64 = kani::any();

    let part = link_estimate::measured_part_of(rtt, loss);

    assert!(
        part >= link_estimate::RTT_QUANTUM_MS,
        "a round trip is one quantum at least, whatever its value"
    );
    assert!(
        part <= link_estimate::NATIVE_LINK_MAX - link_estimate::NATIVE_LINK_FLOOR,
        "a native link stays under its maximum, floor included"
    );
}

/// A longer round trip never rounds to less.
#[kani::proof]
fn the_rounded_round_trip_never_drops_when_the_round_trip_grows() {
    let (short, long) = (any_duration(), any_duration());
    kani::assume(short <= long);

    assert!(
        link_estimate::rounded_rtt_ms(short) <= link_estimate::rounded_rtt_ms(long),
        "a slower round trip cannot round to a smaller number of milliseconds"
    );
    assert!(
        link_estimate::rounded_rtt_ms(short) >= u64::from(link_estimate::RTT_QUANTUM_MS),
        "a round trip is one quantum at least"
    );
}

/// The rounded round trip from which the raised part is at the cap at any loss: the cap, since the raised
/// part is the rounded round trip divided by a square of at most a million.
const CAP_MS: u64 = (link_estimate::NATIVE_LINK_MAX - link_estimate::NATIVE_LINK_FLOOR) as u64;

/// A rounded round trip of the cap or more raises to the cap, at any loss. With the two harnesses below,
/// which cover the rounded round trips under the cap, the order holds for every round trip.
#[kani::proof]
fn a_long_round_trip_is_at_the_cap() {
    let rounded: u64 = kani::any();
    let loss: u64 = kani::any();
    kani::assume(rounded >= CAP_MS);

    assert_eq!(
        u64::from(link_estimate::raised_part(rounded, loss)),
        CAP_MS,
        "a rounded round trip of the cap or more costs the cap whatever the loss"
    );
}

/// A longer rounded round trip under the cap never lowers the raised part, at any loss up to the whole.
#[kani::proof]
fn the_raised_part_never_drops_when_the_round_trip_grows() {
    let (short, long): (u16, u16) = (kani::any(), kani::any());
    let loss: u16 = kani::any();
    kani::assume(short <= long && u64::from(long) < CAP_MS && loss <= 1_000);

    let better = link_estimate::raised_part(u64::from(short), u64::from(loss));
    let worse = link_estimate::raised_part(u64::from(long), u64::from(loss));

    assert!(
        better <= worse,
        "a link that is slower at the same loss cannot cost less"
    );
}

/// More loss never lowers the raised part of a round trip under the cap. A loss past the whole is taken
/// at the loss cap, which `the_measured_part_is_bounded_for_every_reading` covers.
#[kani::proof]
fn the_raised_part_never_drops_when_the_loss_grows() {
    let rounded: u16 = kani::any();
    let (little, much): (u16, u16) = (kani::any(), kani::any());
    kani::assume(u64::from(rounded) < CAP_MS && little <= much && much <= 1_000);

    let better = link_estimate::raised_part(u64::from(rounded), u64::from(little));
    let worse = link_estimate::raised_part(u64::from(rounded), u64::from(much));

    assert!(
        better <= worse,
        "a link that loses more at the same round trip cannot cost less"
    );
}

/// The loss average stays within its cap, and moves toward the sample without passing it.
#[kani::proof]
fn the_loss_average_moves_toward_the_sample_and_stays_capped() {
    let previous: u64 = kani::any();
    let sample: u64 = kani::any();
    kani::assume(previous <= link_estimate::LOSS_MAX_PERMILLE);
    // `sampled_loss` takes the sample with `min` of the cap, so the sample is under it by construction.
    kani::assume(sample <= link_estimate::LOSS_MAX_PERMILLE);

    let average = link_estimate::averaged_loss(previous, sample);

    assert!(
        average <= link_estimate::LOSS_MAX_PERMILLE,
        "the average of two values under the cap is under the cap"
    );
    if sample > previous {
        assert!(
            previous < average && average <= sample,
            "a higher sample raises the average, and the average does not pass it"
        );
    } else if sample < previous {
        assert!(
            sample <= average && average < previous,
            "a lower sample lowers the average, and the average does not pass it"
        );
    } else {
        assert!(
            average == previous,
            "a sample equal to the average keeps it"
        );
    }
    assert!(
        link_estimate::decayed_loss(previous) <= previous,
        "a quiet link never gains loss"
    );
}

/// The cost of a link is never the unusable cost, so the graph keeps the link.
#[kani::proof]
fn a_link_cost_is_never_the_infinite_cost() {
    let floor: u32 = kani::any();
    let has_measure: bool = kani::any();
    let measured: u32 = kani::any();

    let cost = link_estimate::link_cost(floor, has_measure.then_some(measured));

    assert!(
        LinkMetric::new(cost).is_usable(),
        "a finite floor and a measured part make a finite cost"
    );
}

/// Decision D5: two links of a route through a browser cost more than the longest native route.
#[kani::proof]
fn a_route_through_a_browser_costs_more_than_any_native_route() {
    let first_has: bool = kani::any();
    let first: u32 = kani::any();
    let second_has: bool = kani::any();
    let second: u32 = kani::any();

    let native_link =
        link_estimate::link_cost(link_estimate::NATIVE_LINK_FLOOR, first_has.then_some(first));
    let browser_link = link_estimate::link_cost(
        link_estimate::BROWSER_LINK_FLOOR + link_estimate::NATIVE_LINK_FLOOR,
        second_has.then_some(second),
    );

    let longest_native_route =
        (u64::from(MAX_CELL_HOPS) + 1) * u64::from(link_estimate::NATIVE_LINK_MAX);
    assert!(
        u64::from(native_link) + u64::from(browser_link) > longest_native_route,
        "a native link and a browser link together outweigh a native route of every link it may cross"
    );
}

/// The held cost is the advertised one or the fresh one, and a fresh cost outside the band is advertised.
#[kani::proof]
fn the_held_cost_is_the_advertised_cost_only_inside_the_band() {
    let floor: u32 = kani::any();
    let fresh: u32 = kani::any();
    let has_advertised: bool = kani::any();
    let advertised: u32 = kani::any();

    let held = link_estimate::held_cost(floor, has_advertised.then_some(advertised), fresh);

    if has_advertised {
        let extra_floor = floor.saturating_sub(link_estimate::NATIVE_LINK_FLOOR);
        let band = link_estimate::HOLD_BAND.max(advertised.saturating_sub(extra_floor) / 5);
        assert!(
            held == advertised || held == fresh,
            "the cost that goes out is the old one or the fresh one"
        );
        if fresh.abs_diff(advertised) >= band {
            assert!(held == fresh, "a move of a band or more is advertised");
        } else {
            assert!(held == advertised, "a move inside the band is held");
        }
    } else {
        assert!(
            held == fresh,
            "a link never advertised goes out at its fresh cost"
        );
    }
}
