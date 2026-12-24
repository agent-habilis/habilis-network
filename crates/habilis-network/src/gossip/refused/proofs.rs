//! Kani proofs of the step of a refused frame, for every kind class and every fact.

use crate::gossip::refused::{KindClass, Refused, RefusedFacts};

/// A symbolic kind class.
fn any_class() -> KindClass {
    let pick: u8 = kani::any();
    match pick % 5 {
        0 => KindClass::Goodbye,
        1 => KindClass::Alive,
        2 => KindClass::Membership,
        3 => KindClass::PeerInfo,
        _ => KindClass::Data,
    }
}

/// A refused membership frame yields no observation, a goodbye of a known key always ends that session,
/// and only an address card keeps an address.
#[kani::proof]
fn a_refused_frame_never_changes_the_roster_and_a_goodbye_of_a_known_key_ends_its_session() {
    let facts = RefusedFacts {
        class: any_class(),
        key_known: kani::any(),
        claims_held_nickname: kani::any(),
    };

    let step = Refused::of(facts);

    if matches!(
        facts.class,
        KindClass::Alive | KindClass::Membership | KindClass::Goodbye
    ) && !(facts.class == KindClass::Goodbye && facts.key_known)
    {
        assert!(
            matches!(step, Refused::Drop { .. }),
            "a refused membership frame yields no observation"
        );
    }
    if facts.class == KindClass::Goodbye && facts.key_known {
        assert_eq!(
            step,
            Refused::EndSession,
            "a goodbye of a known key ends that key's session"
        );
    }
    if let Refused::Relay {
        retain_address,
        ask_proof,
    } = step
    {
        assert_eq!(
            retain_address,
            facts.class == KindClass::PeerInfo,
            "only an address card retains an address"
        );
        assert_eq!(
            ask_proof, facts.claims_held_nickname,
            "a card or a data frame asks for the proof exactly when its author claims a held nickname"
        );
    }
    if let Refused::Drop { ask_proof } = step {
        assert_eq!(
            ask_proof,
            facts.class == KindClass::Alive
                || (facts.class == KindClass::Membership && facts.claims_held_nickname),
            "a dropped frame asks for the proof on an alive beat, and on a membership frame of a claim on a held name"
        );
    }
    if facts.class == KindClass::Data {
        assert_eq!(
            step,
            Refused::Relay {
                retain_address: false,
                ask_proof: facts.claims_held_nickname,
            },
            "a data frame is relayed with the mark of a refusal and keeps no address"
        );
    }
    kani::cover!(step == Refused::EndSession, "a goodbye that ends a session");
    kani::cover!(
        matches!(
            step,
            Refused::Relay {
                retain_address: true,
                ..
            }
        ),
        "a card that keeps its address"
    );
    kani::cover!(
        matches!(
            step,
            Refused::Relay {
                ask_proof: true,
                ..
            }
        ),
        "a frame of a claimant of a held nickname that is asked for its proof"
    );
    kani::cover!(
        facts.class == KindClass::Goodbye
            && !facts.key_known
            && matches!(step, Refused::Drop { .. }),
        "a goodbye of a key that nobody holds"
    );
}
