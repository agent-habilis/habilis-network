//! Kani proofs of the policy table of the co-host: who claims, when, and whether the claim probes first.

use std::time::Duration;

use crate::daemon::cohost_arm::{
    self, LadderFacts, StartupWait, claims_at_startup, cohost_after_a_yield, may_cohost,
    probes_before_claim, rival_recheck_applies,
};
use crate::daemon::config::CoHostPolicy;

/// A wait of the event loop with any times, in whole seconds.
fn any_wait() -> StartupWait {
    StartupWait {
        since_start: Duration::from_secs(kani::any()),
        grace: Duration::from_secs(kani::any()),
    }
}

/// A policy that never co-hosts never does anything of the beacon: it does not co-host whatever the mesh
/// and the wait, it claims nothing at startup, it asks nobody who serves the rendezvous, on a public mesh or
/// not, and it never probes to claim because it never claims.
#[kani::proof]
fn a_session_that_never_co_hosts_never_claims_or_rechecks() {
    let meshed: bool = kani::any();
    let public: bool = kani::any();

    assert!(
        !may_cohost(CoHostPolicy::Never, meshed, any_wait()),
        "it never co-hosts"
    );
    assert!(
        !claims_at_startup(CoHostPolicy::Never),
        "it claims nothing at startup"
    );
    assert!(
        !rival_recheck_applies(CoHostPolicy::Never, public),
        "it asks nobody who serves the rendezvous"
    );
    kani::cover!(
        meshed && public,
        "a meshed session on a public mesh is reachable"
    );
}

/// A creator that yielded probes before its next claim, and so does every other policy but the creator that
/// has not yielded: whatever the policy, the claim after a yield reads the id first, or the contest would go
/// round again. Only the origin of a mesh (`Eager`) claims with no probe.
#[kani::proof]
fn the_claim_after_a_yield_always_probes_first() {
    let policy: CoHostPolicy = kani::any();

    let after = cohost_after_a_yield(policy);

    assert!(
        probes_before_claim(after),
        "a claim after a yield reads the rendezvous first"
    );
    assert_eq!(
        probes_before_claim(policy),
        policy != CoHostPolicy::Eager,
        "only the mesh origin claims with no probe"
    );
    kani::cover!(policy == CoHostPolicy::Eager, "the creator is reachable");
}

/// A member that claims at startup may co-host at once, whatever the mesh and the wait; a deferred joiner
/// may once it is meshed or its grace has passed, and not before; the other policies do not wait.
#[kani::proof]
fn a_startup_claimer_may_cohost_and_a_deferred_joiner_waits_for_its_mesh_or_its_grace() {
    let policy: CoHostPolicy = kani::any();
    let meshed: bool = kani::any();
    let wait = any_wait();

    let may = may_cohost(policy, meshed, wait);

    if claims_at_startup(policy) {
        assert!(may, "a startup claimer may co-host at once");
    }
    if policy == CoHostPolicy::Deferred {
        assert_eq!(
            may,
            meshed || wait.since_start >= wait.grace,
            "a deferred joiner co-hosts once meshed or after its grace"
        );
    }
    kani::cover!(
        policy == CoHostPolicy::Deferred && may && !meshed,
        "a joiner past its grace is reachable"
    );
    kani::cover!(
        policy == CoHostPolicy::Deferred && !may,
        "a joiner that waits is reachable"
    );
}

/// A member reads the busy rungs of the ladder by itself exactly when it is not meshed, holds no beacon,
/// has a ladder, and no walk of the reclaim window acts for it (a walk acts only when the member may co-host
/// and the window is open): a `discover` session included.
#[kani::proof]
fn a_member_reads_the_ladder_exactly_when_nothing_else_reads_it_for_it() {
    let facts = LadderFacts {
        cohost: kani::any(),
        meshed: kani::any(),
        wait: any_wait(),
        ladder_len: kani::any(),
        holds_beacon: kani::any(),
        reclaim_open: kani::any(),
    };

    let reads = cohost_arm::reads_ladder_while_unmeshed(facts);

    let walk_acts = may_cohost(facts.cohost, facts.meshed, facts.wait) && facts.reclaim_open;
    assert_eq!(
        reads,
        !facts.meshed && !facts.holds_beacon && !walk_acts && facts.ladder_len > 0,
        "the ladder is read when nobody else walks it"
    );
    if facts.cohost == CoHostPolicy::Never
        && !facts.meshed
        && !facts.holds_beacon
        && facts.ladder_len > 0
    {
        assert!(
            reads,
            "a discover session reads the ladder while it is not meshed"
        );
    }
    kani::cover!(reads, "a read is reachable");
    kani::cover!(
        !reads && facts.reclaim_open && !facts.meshed,
        "a walk that acts is reachable"
    );
}
