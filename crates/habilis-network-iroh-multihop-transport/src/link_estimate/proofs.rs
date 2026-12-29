//! Kani proofs of the cost of a link: the integer math has no overflow and no division by zero, and the
//! costs keep the order that the routes rely on.

use std::time::Duration;

use crate::cell::MAX_CELL_HOPS;
use crate::{HandleConfig, link_estimate};

/// Any round trip: whole seconds up to `u64::MAX` and the nanoseconds of a valid `Duration`.
fn any_duration() -> Duration {
    let seconds: u64 = kani::any();
    let nanoseconds: u32 = kani::any();
    kani::assume(nanoseconds < 1_000_000_000);
    Duration::new(seconds, nanoseconds)
}

/// The measured part of any round trip under any loss stays between one quantum and the native cap. It uses the
/// contract of `raised_part`.
#[kani::proof]
#[kani::stub_verified(link_estimate::raised_part)]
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
    kani::cover!(
        part == link_estimate::RTT_QUANTUM_MS,
        "a quick link costs one quantum"
    );
    kani::cover!(
        part == link_estimate::NATIVE_LINK_MAX - link_estimate::NATIVE_LINK_FLOOR,
        "a slow or lossy link is at the cap"
    );
}

/// A round trip of the cap or more rounds to the cap or more, over every `Duration` up to `Duration::MAX`.
#[kani::proof]
fn a_round_trip_of_the_cap_rounds_to_the_cap_or_more() {
    let rtt = any_duration();
    kani::assume(rtt >= Duration::from_millis(cap_ms()));

    assert!(
        link_estimate::rounded_rtt_ms(rtt) >= cap_ms(),
        "rounding up never takes a round trip below the cap"
    );
    kani::cover!(rtt == Duration::MAX, "the longest round trip");
}

/// The rounded round trip from which the raised part is at the cap at any loss: the cap, since the raised
/// part is the rounded round trip divided by a square of at most a million.
fn cap_ms() -> u64 {
    u64::from(link_estimate::NATIVE_LINK_MAX - link_estimate::NATIVE_LINK_FLOOR)
}

/// The contract of `raised_part`: the loss never lowers the rounded round trip, and the part never passes the cap.
/// `the_measured_part_is_bounded_for_every_reading` uses it. The order under the cap is too wide for a harness (two
/// symbolic divisions took minutes), so the unit tests sweep it.
#[kani::proof_for_contract(link_estimate::raised_part)]
fn the_raised_part_is_the_round_trip_or_more_up_to_the_cap() {
    let rounded: u64 = kani::any();
    let loss: u64 = kani::any();

    let part = link_estimate::raised_part(rounded, loss);

    kani::cover!(
        u64::from(part) == cap_ms() && loss > 750,
        "a loss past the loss cap"
    );
    kani::cover!(
        u64::from(part) == rounded && rounded < cap_ms() && loss == 0,
        "a link with no loss costs its round trip"
    );
}

/// The contract of `averaged_loss`: the average moves toward the sample and does not pass it, so two values under the
/// loss cap give an average under it. `a_loss_sample_never_passes_the_cap` uses it.
#[kani::proof_for_contract(link_estimate::averaged_loss)]
fn the_loss_average_moves_toward_the_sample_and_does_not_pass_it() {
    let previous: u64 = kani::any();
    let sample: u64 = kani::any();

    let average = link_estimate::averaged_loss(previous, sample);

    kani::cover!(average > previous, "a sample above the average");
    kani::cover!(average < previous, "a sample below the average");
}

/// A quiet link never gains loss.
#[kani::proof]
fn a_decayed_loss_is_never_higher() {
    let loss: u64 = kani::any();
    kani::assume(loss <= link_estimate::LOSS_MAX_PERMILLE);

    assert!(
        link_estimate::decayed_loss(loss) <= loss,
        "a decay takes a part of the loss away"
    );
    kani::cover!(
        link_estimate::decayed_loss(loss) < loss,
        "a loss that decays"
    );
}

/// The contract of `link_cost`: the cost is never the unusable cost, so the graph keeps the link, and it is never under
/// the floor of the node. `a_route_through_a_browser_costs_more_than_any_native_route` uses it.
#[kani::proof_for_contract(link_estimate::link_cost)]
fn a_link_cost_is_usable_and_never_under_the_floor() {
    let floor: u32 = kani::any();
    let has_measure: bool = kani::any();
    let measured: u32 = kani::any();

    let cost = link_estimate::link_cost(floor, has_measure.then_some(measured));

    kani::cover!(floor == u32::MAX, "a floor at the top of the range");
    kani::cover!(cost > floor, "a measured part above the floor");
}

/// Decision D5: two links of a route through a browser cost more than the longest native route. The floors
/// alone give it, so the contract of `link_cost` is enough.
#[kani::proof]
#[kani::stub_verified(link_estimate::link_cost)]
fn a_route_through_a_browser_costs_more_than_any_native_route() {
    let first_has: bool = kani::any();
    let first: u32 = kani::any();
    let second_has: bool = kani::any();
    let second: u32 = kani::any();

    let native_link = link_estimate::link_cost(
        HandleConfig::default().link_cost,
        first_has.then_some(first),
    );
    let browser_link = link_estimate::link_cost(
        HandleConfig::for_browser().link_cost,
        second_has.then_some(second),
    );

    let longest_native_route =
        (u64::from(MAX_CELL_HOPS) + 1) * u64::from(link_estimate::NATIVE_LINK_MAX);
    assert!(
        u64::from(native_link) + u64::from(browser_link) > longest_native_route,
        "a native link and a browser link together outweigh a native route of every link it may cross"
    );
    kani::cover!(first_has && second_has, "both links measured");
    kani::cover!(!first_has && !second_has, "both links unmeasured");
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
        kani::cover!(
            held == advertised && fresh != advertised,
            "a fresh cost inside the band is held"
        );
        kani::cover!(
            held == fresh && fresh != advertised,
            "a fresh cost outside the band is advertised"
        );
    } else {
        assert!(
            held == fresh,
            "a link never advertised goes out at its fresh cost"
        );
    }
}

/// The band is the band of the native part: a browser link, whose cost is shifted up by the browser floor,
/// holds and moves exactly as the same link without the shift.
#[kani::proof]
fn a_browser_link_holds_and_moves_as_the_same_native_link() {
    let native_advertised: u32 = kani::any();
    let native_fresh: u32 = kani::any();
    kani::assume(native_advertised >= link_estimate::NATIVE_LINK_FLOOR);
    kani::assume(
        native_advertised
            .checked_add(link_estimate::BROWSER_LINK_FLOOR)
            .is_some(),
    );
    kani::assume(
        native_fresh
            .checked_add(link_estimate::BROWSER_LINK_FLOOR)
            .is_some(),
    );
    let shift = link_estimate::BROWSER_LINK_FLOOR;

    let native = link_estimate::held_cost(
        link_estimate::NATIVE_LINK_FLOOR,
        Some(native_advertised),
        native_fresh,
    );
    let browser = link_estimate::held_cost(
        shift + link_estimate::NATIVE_LINK_FLOOR,
        Some(shift + native_advertised),
        shift + native_fresh,
    );

    assert_eq!(
        browser,
        shift + native,
        "a browser floor does not widen or narrow the band of a link"
    );
    kani::cover!(
        native == native_advertised && native_fresh != native_advertised,
        "a move inside the band is held"
    );
    kani::cover!(
        native == native_fresh && native_fresh != native_advertised,
        "a move outside the band goes out"
    );
}

/// A loss sample of at least the floor of datagrams never divides by zero, and the average it gives is
/// under the cap even when more is reported lost than was sent. It uses the contract of `averaged_loss`.
#[kani::proof]
#[kani::stub_verified(link_estimate::averaged_loss)]
fn a_loss_sample_never_passes_the_cap() {
    let previous: u64 = kani::any();
    let sent: u64 = kani::any();
    let lost: u64 = kani::any();
    kani::assume(previous <= link_estimate::LOSS_MAX_PERMILLE);
    kani::assume(sent >= link_estimate::LOSS_SAMPLE_FLOOR);

    let average = link_estimate::sampled_loss(previous, sent, lost);

    assert!(
        average <= link_estimate::LOSS_MAX_PERMILLE,
        "a sample is capped, so the average stays under the cap"
    );
    kani::cover!(lost > sent, "more lost than sent is clamped");
}
