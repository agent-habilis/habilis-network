//! Kani proofs of when the candidates in hand are enough.

use crate::gather::{self, Candidates, Expects, GatherStep};

/// Gathering stops only with a local candidate, a srflx one when servers are configured, and a full quiet period; and
/// it stops whenever those hold, whatever the counts.
#[kani::proof]
fn gathering_stops_exactly_with_a_local_candidate_a_wanted_srflx_and_a_quiet_period() {
    let local: usize = kani::any();
    let srflx: usize = kani::any();
    let quiet: f64 = kani::any();
    let expects = if kani::any() {
        Expects::Srflx
    } else {
        Expects::HostOnly
    };

    let step = gather::gather_step(Candidates { local, srflx }, quiet, expects);

    let enough =
        local >= 1 && (srflx >= 1 || expects == Expects::HostOnly) && quiet >= gather::ICE_QUIET_MS;
    assert_eq!(
        step == GatherStep::Done,
        enough,
        "done exactly when the candidates in hand are enough"
    );
    kani::cover!(
        step == GatherStep::Done && expects == Expects::Srflx,
        "done with a srflx wait"
    );
    kani::cover!(
        step == GatherStep::Done && expects == Expects::HostOnly,
        "done with no wait"
    );
    kani::cover!(
        step == GatherStep::Poll && local >= 1 && quiet >= gather::ICE_QUIET_MS,
        "a wanted srflx is missing"
    );
}
