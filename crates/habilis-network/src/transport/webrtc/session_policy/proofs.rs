//! Kani proofs of who waits for the offer of a session.

use crate::transport::probe::PathKind;
use crate::transport::webrtc::offer::Offer;
use crate::transport::webrtc::session_policy::{
    self, Gate, Leave, MemberLink, PairFacts, Role, Session, SessionPlan,
};

/// A pinned spec, not a discovery: this restates the rule of `waits_for_the_offer` beside the seven unit rows of the
/// `webrtc` tests, so that a change of the rule must change this line too. Only the higher id waits for the offer, and not when it wants the session, when it has no link to a member or when its proof of a
/// direct path is stale (it was proven, and the selected path now reads as the relay or multihop). The policy
/// of one end does not say that the other end offers: each end reads its own path, so the two can disagree,
/// and no property of the pair follows from one end alone.
#[kani::proof]
fn only_the_higher_id_waits_and_not_when_it_must_offer() {
    let facts = any_facts();

    let waits = session_policy::waits_for_the_offer(facts);

    let is_higher = facts.role == Role::Higher;
    let is_alone = facts.member_link == MemberLink::Absent;
    let proof_lost =
        facts.proven && matches!(facts.kind, Some(PathKind::Relay | PathKind::Multihop));
    assert_eq!(
        waits,
        is_higher && !facts.wanted && !is_alone && !proof_lost,
        "the higher id waits unless it wants the session, has no link to a member or lost its proof"
    );
    kani::cover!(waits, "the higher id waits");
    kani::cover!(
        is_higher && !waits && facts.wanted && !is_alone,
        "a wanted session makes the higher id offer"
    );
    kani::cover!(
        is_higher && !waits && is_alone && !facts.wanted && !proof_lost,
        "a higher id with no link to a member offers"
    );
    kani::cover!(
        is_higher && !waits && proof_lost,
        "a lost proof makes the higher id offer"
    );
    kani::cover!(!is_higher && !waits, "the lower id never waits");
}

/// The facts of one end of a pair, every one symbolic.
fn any_facts() -> PairFacts {
    PairFacts {
        gate: kani::any(),
        needs_lane: kani::any(),
        kind: kani::any(),
        proven: kani::any(),
        role: kani::any(),
        wanted: kani::any(),
        member_link: kani::any(),
        session: kani::any(),
    }
}

/// What the plan says of any pair, from the facts of this node. A pair that wants a session and is
/// neither pinned nor cold gets an offer, unless this end is the higher id that waits to be dialled; a
/// node that wants the session never waits; a demotion takes the proof back only when no session is attached, and
/// then the offer is not a UDP race; a nudge needs the session that it moves the connection onto; the plan
/// leaves a pair under UDP only when UDP is selected and the pair does not need the lane.
#[kani::proof]
fn the_plan_offers_to_a_pair_that_wants_a_session_unless_it_waits_to_be_dialled() {
    let facts = any_facts();

    let plan = session_policy::session_plan(facts);

    let wants = session_policy::wants_session(facts.needs_lane, facts.kind, facts.proven);
    let waits = session_policy::waits_for_the_offer(facts);
    if facts.gate == Gate::Open && wants && !waits {
        assert!(
            matches!(plan, SessionPlan::Offer { .. }),
            "a pair that wants a session, and that this end does not wait for, is offered one"
        );
    }
    if facts.gate == Gate::Open && wants && facts.wanted {
        assert!(
            matches!(plan, SessionPlan::Offer { .. }),
            "a node that wants the session is never made to wait for an offer"
        );
    }
    if let SessionPlan::Offer {
        offer,
        demote,
        nudge,
    } = plan
    {
        assert!(
            !(demote && nudge),
            "a demotion and a nudge exclude each other"
        );
        if demote {
            assert!(
                facts.session == Session::Absent,
                "the proof is taken back only with no session attached"
            );
            assert!(
                offer != Offer::UdpRace,
                "after a loss the round is not a race"
            );
        }
        if nudge {
            assert!(
                facts.session == Session::Attached,
                "a nudge needs the session that the connection moves onto"
            );
        }
        assert_eq!(
            offer == Offer::Lane,
            facts.needs_lane,
            "the lane offer is for the pair that needs it"
        );
    }
    if plan == SessionPlan::LeaveUnderUdp {
        assert!(
            facts.kind == Some(PathKind::Ip) && !facts.needs_lane,
            "a pair is left under UDP only when UDP is selected and the lane is not needed"
        );
    }
    kani::cover!(
        matches!(plan, SessionPlan::Offer { demote: true, .. }),
        "a demotion is reachable"
    );
    kani::cover!(
        matches!(plan, SessionPlan::Offer { nudge: true, .. }),
        "a nudge is reachable"
    );
    kani::cover!(
        plan == SessionPlan::LeaveUnderUdp,
        "a pair left under UDP is reachable"
    );
    kani::cover!(
        plan == SessionPlan::Leave(Leave::WaitsForTheOffer),
        "a wait for the offer is reachable"
    );
}

/// Two ends of a pair read the same path, and neither wants the session. At most one of them offers, the
/// lower id, unless the higher id has no link to a member or the proof of a direct path is lost. Then the
/// two can both offer. That is the normal case for a new member, and the acceptor settles the crossing
/// for the lower id. The test `a_new_member_and_a_peer_with_room_that_both_offer_end_with_one_session`
/// holds that crossing.
#[kani::proof]
fn two_ends_that_read_the_same_path_do_not_both_offer_unless_the_higher_id_must() {
    let lower = PairFacts {
        role: Role::Lower,
        wanted: false,
        ..any_facts()
    };
    let higher = PairFacts {
        role: Role::Higher,
        member_link: kani::any(),
        ..lower
    };

    let lower_plan = session_policy::session_plan(lower);
    let higher_plan = session_policy::session_plan(higher);

    let both_offer = matches!(lower_plan, SessionPlan::Offer { .. })
        && matches!(higher_plan, SessionPlan::Offer { .. });
    let proof_lost =
        lower.proven && matches!(lower.kind, Some(PathKind::Relay | PathKind::Multihop));
    let is_alone = higher.member_link == MemberLink::Absent;
    if !proof_lost && !is_alone {
        assert!(
            !both_offer,
            "one offer crosses per pair when the higher id can wait"
        );
    }
    kani::cover!(
        both_offer && proof_lost && !is_alone,
        "two offers with a lost proof are reachable"
    );
    kani::cover!(
        both_offer && is_alone && !proof_lost,
        "two offers with a higher id that has no link are reachable"
    );
    kani::cover!(
        matches!(lower_plan, SessionPlan::Offer { .. })
            && !matches!(higher_plan, SessionPlan::Offer { .. }),
        "only the lower id offering is reachable"
    );
}

/// The witness of the stuck matrix: two ends with the same reading of a pair that needs the lane, where
/// neither offers. The higher id waits to be dialled, and the lower id leaves the pair alone because no
/// send has warmed it. Nothing moves the pair until this node wants the session: the input to the decision of
/// when a cold lane pair gets its session.
#[kani::proof]
fn a_cold_pair_that_needs_the_lane_has_no_end_that_offers() {
    let lower = PairFacts {
        role: Role::Lower,
        needs_lane: true,
        wanted: false,
        gate: Gate::HeldBack,
        ..any_facts()
    };
    let higher = PairFacts {
        role: Role::Higher,
        gate: Gate::Open,
        ..lower
    };

    let lower_plan = session_policy::session_plan(lower);
    let higher_plan = session_policy::session_plan(higher);

    let neither_offers = !matches!(lower_plan, SessionPlan::Offer { .. })
        && !matches!(higher_plan, SessionPlan::Offer { .. });
    kani::cover!(
        neither_offers,
        "no end offering to a cold lane pair is reachable (the stuck matrix)"
    );
    kani::cover!(
        !matches!(lower_plan, SessionPlan::Offer { .. })
            && matches!(higher_plan, SessionPlan::Offer { .. }),
        "the higher end offering after its proof is lost is reachable"
    );
}

/// A WITNESS, not a fix: the stuck row of issue 127 is still open, and the decision on it is the user's. Two ends that read different paths of one pair: the lower id reads UDP
/// and needs no lane, so it wants no session and offers nothing; the higher id reads the relay, holds no
/// frame and has no proof, so it wants a session and waits to be dialled. Neither end offers.
#[kani::proof]
fn witness_issue_127_two_ends_that_read_different_paths_leave_a_pair_with_no_offer() {
    let lower = PairFacts {
        gate: Gate::Open,
        needs_lane: false,
        kind: Some(PathKind::Ip),
        role: Role::Lower,
        ..any_facts()
    };
    let higher = PairFacts {
        gate: Gate::Open,
        needs_lane: false,
        kind: Some(PathKind::Relay),
        proven: false,
        wanted: false,
        member_link: MemberLink::Up,
        role: Role::Higher,
        session: lower.session,
    };

    let lower_plan = session_policy::session_plan(lower);
    let higher_plan = session_policy::session_plan(higher);

    assert_eq!(
        lower_plan,
        SessionPlan::LeaveUnderUdp,
        "the end that reads UDP leaves the pair under UDP"
    );
    assert_eq!(
        higher_plan,
        SessionPlan::Leave(Leave::WaitsForTheOffer),
        "the end that reads the relay waits to be dialled"
    );
    kani::cover!(
        !matches!(lower_plan, SessionPlan::Offer { .. })
            && !matches!(higher_plan, SessionPlan::Offer { .. }),
        "neither end offers (the stuck row of issue 127)"
    );
}

/// A WITNESS of the two ways out of the stuck row that the issue names, which production has and a pair that only gossips never reaches: the higher id offers when it wants
/// the session, and when its proof of a direct path is stale (proven, and the path now reads as the relay).
#[kani::proof]
fn witness_issue_127_the_ways_out_of_the_stuck_row_are_to_want_it_and_a_stale_proof() {
    let wanted: bool = kani::any();
    let proven: bool = kani::any();
    kani::assume(wanted || proven);
    let higher = PairFacts {
        gate: Gate::Open,
        needs_lane: false,
        kind: Some(PathKind::Relay),
        proven,
        wanted,
        member_link: MemberLink::Up,
        role: Role::Higher,
        session: kani::any(),
    };

    let plan = session_policy::session_plan(higher);

    assert!(
        matches!(plan, SessionPlan::Offer { .. }),
        "a higher id that wants the session or whose proof is stale offers"
    );
    kani::cover!(wanted && !proven, "to want the session is a way out");
    kani::cover!(proven && !wanted, "a stale proof is a way out");
}
