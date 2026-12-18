//! Kani proofs of the tuning floors.

use std::time::Duration;

use crate::tuning::{self, NODE_LEAVE, ROUTER_SHUTDOWN, Tuning};

/// Every relay time has a floor of one millisecond, and the cap of the backoff is never under the
/// return probe interval, for any override.
#[kani::proof]
fn the_relay_times_keep_their_floors_for_any_override() {
    let mut tuning = Tuning::DEFAULTS;
    tuning.relay_liveness_interval = any_span();
    tuning.relay_return_probe_interval = any_span();
    tuning.relay_return_hold = any_span();
    tuning.relay_reprobe_backoff_max = any_span();
    tuning.relay_home_settle = any_span();

    let times = tuning::relay_times(&tuning);

    let floor = Duration::from_millis(1);
    assert!(
        times.liveness_interval >= floor,
        "the liveness interval keeps its floor"
    );
    assert!(
        times.return_probe_interval >= floor,
        "the probe interval keeps its floor"
    );
    assert!(times.return_hold >= floor, "the hold keeps its floor");
    assert!(times.home_settle >= floor, "the settle keeps its floor");
    assert!(
        times.reprobe_backoff_max >= times.return_probe_interval,
        "the backoff cap is never under the base interval"
    );
    kani::cover!(
        tuning.relay_reprobe_backoff_max < tuning.relay_return_probe_interval,
        "a cap under the base is raised"
    );
}

/// The leave wait never drops under the bound that the leave itself needs, for any router bound.
#[kani::proof]
fn the_leave_wait_covers_the_router_shutdown() {
    let router = any_span();

    let wait = tuning::node_leave_for(router);

    assert!(wait >= NODE_LEAVE, "the leave wait is at least the default");
    assert!(
        wait >= router.max(ROUTER_SHUTDOWN),
        "the leave wait covers the router bound"
    );
    kani::cover!(router < ROUTER_SHUTDOWN, "a router bound under the default");
    kani::cover!(router > ROUTER_SHUTDOWN, "a router bound over the default");
}

/// A symbolic span.
fn any_span() -> Duration {
    Duration::new(
        kani::any(),
        kani::any_where(|nanos: &u32| *nanos < 1_000_000_000),
    )
}
