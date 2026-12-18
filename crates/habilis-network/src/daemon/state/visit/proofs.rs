//! Kani proofs of the visit of a member to the rendezvous, for every fact and every clock.

use crate::daemon::state::visit::VisitFacts;

/// Facts of the proof, with a count of ticks for the time.
fn any_facts() -> VisitFacts<u8> {
    VisitFacts {
        hosts: kani::any(),
        linked: kani::any(),
        released: kani::any(),
        comeback_until: if kani::any() { Some(kani::any()) } else { None },
        dwell_until: if kani::any() { Some(kani::any()) } else { None },
        links: kani::any_where(|count: &usize| *count < 4),
        release_links: kani::any_where(|count: &usize| *count < 4),
    }
}

/// The host never lets go of the rendezvous and always wants it; a member lets go only when it holds the link,
/// has not let go, has links enough, and its visit has lasted its dwell.
#[kani::proof]
fn the_host_never_releases_and_nobody_releases_before_the_visit_has_lasted() {
    let facts = any_facts();
    let now: u8 = kani::any();

    let release = facts.should_release(now);

    if facts.hosts {
        assert!(!release, "the host never lets go of the rendezvous");
        assert!(facts.wanted(now), "the host always wants the rendezvous");
    }
    if release {
        assert!(
            facts.dwell_until.is_none_or(|until| now >= until),
            "no release before the dwell ends"
        );
        assert!(
            facts.links >= facts.release_links && facts.linked && !facts.released,
            "a release needs the link, links enough, and no earlier release"
        );
        assert!(
            !facts.wanted(now) || facts.comeback_until.is_some_and(|until| now < until),
            "a member that lets go wants the rendezvous only for a return that is owed"
        );
    }
    // The converse: a member that holds the link, has not let go, does not host, has links enough and has stayed its dwell
    // does let go. A rule that never released would pass the other direction.
    if facts.linked
        && !facts.released
        && !facts.hosts
        && facts.links >= facts.release_links
        && facts.dwell_until.is_none_or(|until| now >= until)
    {
        assert!(release, "a member that has done its visit lets go");
    }
    kani::cover!(release, "a member lets go");
    kani::cover!(
        !release && facts.linked && !facts.hosts && facts.links >= facts.release_links,
        "a visit that is not over keeps the link"
    );
}

/// A return that is owed from `now` is wanted for its window and no longer: at the end of the window, and after
/// it, a member that has links enough and does not host wants the rendezvous no more, so it cannot graft for ever.
#[kani::proof]
fn an_owed_return_is_wanted_for_its_window_and_no_longer() {
    let owed_at: u8 = kani::any_where(|tick: &u8| *tick < 100);
    let comeback: u8 = kani::any_where(|span: &u8| *span < 100);
    let now: u8 = kani::any();
    let mut facts = any_facts();
    facts.hosts = false;
    facts.release_links = facts.links;
    facts.comeback_until = Some(owed_at + comeback);

    let wanted = facts.wanted(now);

    assert_eq!(
        wanted,
        now < owed_at + comeback,
        "with links enough, a return is wanted exactly inside its window"
    );
    kani::cover!(wanted, "inside the window");
    kani::cover!(!wanted && now >= owed_at, "after the window");
}
