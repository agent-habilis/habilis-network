//! Kani proofs of the plan of an open.

use crate::node::open_plan::{LanePlan, LaneState, OpenFacts, OpenPlan};

/// For every four facts: a refused relay means a direct path in every plan that connects; the open ends up front exactly
/// when only a data channel could carry the bytes and the pair has none and the relay is refused; a failure to dial the
/// data channel ends the open exactly when the relay is refused.
#[kani::proof]
fn a_refused_relay_requires_a_direct_path_and_a_lane_failure_is_fatal_only_then() {
    let lane_states = [LaneState::Unavailable, LaneState::Ready];
    let which: usize = kani::any();
    kani::assume(which < 2);
    let facts = OpenFacts {
        needs_lane: kani::any(),
        lane: lane_states[which],
        relay_ok: kani::any(),
    };

    let plan = OpenPlan::of(facts);

    let refused_up_front =
        facts.needs_lane && facts.lane == LaneState::Unavailable && !facts.relay_ok;
    assert!(
        (plan == OpenPlan::RefuseRelay) == refused_up_front,
        "the open ends up front exactly when only a lane could serve and the pair has none"
    );
    if let OpenPlan::Connect {
        lane,
        require_direct,
    } = plan
    {
        assert!(
            require_direct == !facts.relay_ok,
            "a direct path is required exactly when the relay is refused"
        );
        assert!(
            (lane == LanePlan::Require) == (!facts.relay_ok && lane != LanePlan::Skip),
            "a lane failure is fatal only when the relay is refused"
        );
        assert!(
            (lane != LanePlan::Skip) == (facts.needs_lane && facts.lane == LaneState::Ready),
            "a lane is dialed exactly when it is wanted and possible"
        );
    }
    kani::cover!(
        plan == OpenPlan::RefuseRelay,
        "a relay refused with no lane to take"
    );
    kani::cover!(
        plan == OpenPlan::Connect {
            lane: LanePlan::Require,
            require_direct: true
        },
        "a lane that must succeed"
    );
    kani::cover!(
        plan == OpenPlan::Connect {
            lane: LanePlan::Try,
            require_direct: false
        },
        "a lane that is tried before the relay"
    );
    kani::cover!(
        plan == OpenPlan::Connect {
            lane: LanePlan::Skip,
            require_direct: true
        },
        "a pair that needs no lane and takes no relay"
    );
}
