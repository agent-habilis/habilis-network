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

/// Whether the pair has a use for a session: always when it needs the lane, never while UDP carries it, and always on
/// a path that a session ranks above. On a session, or on no known path, it has one until a direct path was proven.
fn has_a_use_for_a_session(facts: PairFacts) -> bool {
    if facts.needs_lane {
        return true;
    }
    match facts.kind {
        Some(PathKind::Ip) => false,
        Some(PathKind::Relay | PathKind::Multihop) => true,
        Some(PathKind::WebRtc | PathKind::None) | None => !facts.proven,
    }
}

/// Whether this end lets the other one offer: the higher id does, when it has no reason of its own to offer.
fn lets_the_other_end_offer(facts: PairFacts) -> bool {
    let is_off_its_proven_path =
        facts.proven && matches!(facts.kind, Some(PathKind::Relay | PathKind::Multihop));
    let has_its_own_reason =
        facts.wanted || facts.member_link == MemberLink::Absent || is_off_its_proven_path;
    facts.role == Role::Higher && !has_its_own_reason
}

/// The offer to a pair. A proven pair that fell to the relay lost its direct path: with a session, its connection
/// moves onto that session, and with none its proof is taken back. Multihop is peer to peer, so the proof stays.
fn offer_to(facts: PairFacts) -> SessionPlan {
    let fell_to_the_relay = facts.proven && facts.kind == Some(PathKind::Relay);
    let (demote, nudge) = match facts.session {
        Session::Absent => (fell_to_the_relay, false),
        Session::Attached => (false, fell_to_the_relay),
    };
    let offer = match (facts.needs_lane, demote) {
        (true, _) => Offer::Lane,
        (false, true) => Offer::AfterLoss,
        (false, false) => Offer::UdpRace,
    };
    SessionPlan::Offer {
        offer,
        demote,
        nudge,
    }
}

/// The plan of any pair is the one that the rules above give from the facts alone. They call no function of the
/// policy, so a fault in `wants_session` or in `waits_for_the_offer` shows here too.
#[kani::proof]
fn the_plan_of_every_pair_is_the_one_of_the_rules() {
    let facts = any_facts();

    let plan = session_policy::session_plan(facts);

    let expected = match facts.gate {
        Gate::Pinned => SessionPlan::Leave(Leave::Pinned),
        Gate::HeldBack => SessionPlan::Leave(Leave::HeldBack),
        Gate::Open if has_a_use_for_a_session(facts) => {
            if lets_the_other_end_offer(facts) {
                SessionPlan::Leave(Leave::WaitsForTheOffer)
            } else {
                offer_to(facts)
            }
        }
        Gate::Open if facts.kind == Some(PathKind::Ip) => SessionPlan::LeaveUnderUdp,
        Gate::Open => SessionPlan::Leave(Leave::ProvenDirect),
    };
    assert_eq!(plan, expected, "the plan of a pair left the rules");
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
    kani::cover!(
        plan == SessionPlan::Leave(Leave::ProvenDirect),
        "a proven pair that is left alone is reachable"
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
