//! Kani proofs of the candidacy of a member and of the pick among the free ones.

use crate::transport::probe::candidacy::{Candidacy, Hold, Holds, Pass, pick_in_first_group};

/// A symbolic set of reasons.
fn any_holds() -> Holds {
    Holds::holding([
        (Hold::Rendezvous, kani::any()),
        (Hold::Linked, kani::any()),
        (Hold::Pending, kani::any()),
        (Hold::Cooldown, kani::any()),
        (Hold::Blocked, kani::any()),
        (Hold::Unproven, kani::any()),
    ])
}

/// A symbolic pass.
fn any_pass() -> Pass {
    let pick: u8 = kani::any();
    match pick % 5 {
        0 => Pass::Fill,
        1 => Pass::Join,
        2 => Pass::Retry {
            distrust_links: false,
        },
        3 => Pass::Retry {
            distrust_links: true,
        },
        _ => Pass::Offer,
    }
}

/// The rendezvous is a candidate of no pass, a pass that trusts its links never asks a linked member, and the
/// fill never drops a member for a `Pending` path: the line of the log reads the same rule as the pass.
#[kani::proof]
fn the_rendezvous_is_no_candidate_and_each_pass_reads_only_its_own_filters() {
    let holds = any_holds();
    let pass = any_pass();

    let candidacy = Candidacy::of(holds, pass);

    if holds.contains(Hold::Rendezvous) {
        assert!(
            candidacy != Candidacy::Candidate,
            "the rendezvous is a candidate of no pass"
        );
    }
    if candidacy == Candidacy::Candidate
        && pass
            != (Pass::Retry {
                distrust_links: true,
            })
    {
        assert!(
            !holds.contains(Hold::Linked),
            "a pass that trusts its links never asks a linked member"
        );
    }
    if pass == Pass::Fill
        && !holds.contains(Hold::Rendezvous)
        && !holds.contains(Hold::Linked)
        && !holds.contains(Hold::Cooldown)
        && !holds.contains(Hold::Blocked)
    {
        assert_eq!(
            candidacy,
            Candidacy::Candidate,
            "the fill drops a member only for the rendezvous, a link, a cooldown or a block"
        );
    }
    kani::cover!(candidacy == Candidacy::Candidate, "a member that is asked");
    kani::cover!(
        pass == Pass::Fill && holds.contains(Hold::Pending) && candidacy == Candidacy::Candidate,
        "a pending member that the fill asks"
    );
    kani::cover!(
        pass == (Pass::Retry {
            distrust_links: true
        }) && holds.contains(Hold::Linked)
            && !holds.contains(Hold::Pending)
            && candidacy == Candidacy::Candidate,
        "a linked member that a retry after a resume asks"
    );
}

/// In a list that is sorted by lane (natives first), the pick lands in the first group: a browser is never
/// picked while a native is free, and the pick is a valid index.
#[kani::proof]
#[kani::unwind(6)]
fn a_browser_is_never_picked_while_a_native_is_free() {
    let sorted: [bool; 4] = [kani::any(), kani::any(), kani::any(), kani::any()];
    let browsers = sorted.map(u8::from);
    kani::assume(browsers.windows(2).all(|pair| pair[0] <= pair[1]));
    let pick: usize = kani::any();

    let index = pick_in_first_group(&browsers, pick);

    if let Some(index) = index {
        assert!(index < browsers.len(), "the pick is an index of the list");
        assert_eq!(
            browsers[index], browsers[0],
            "the pick is in the first group: a native when one is free"
        );
    }
    kani::cover!(
        browsers[0] == 0 && browsers[3] == 1 && index.is_some(),
        "natives and browsers free, a native picked"
    );
    kani::cover!(browsers[0] == 1 && index.is_some(), "only browsers free");
}
