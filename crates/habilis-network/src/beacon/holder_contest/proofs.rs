//! Kani proofs of the rules of a holder that asks who serves its beacon.

use crate::beacon::holder_contest::{CLAIMS_BEFORE_YIELD, ContestAction, HolderContest};
use crate::beacon::{BeaconNumber, WhoAnswer};

/// The number of each beacon: the contest does not read it.
const BEACON: BeaconNumber = BeaconNumber(1);

/// Two holders of one beacon that each read the other as the rival, for the first time: the one with the
/// higher id yields at once, the other claims again. In this first round exactly one of them yields, whatever
/// the two ids are. What follows the round (the lower id claims again, and yields after
/// `CLAIMS_BEFORE_YIELD` claims if the relay serves the higher id still) is the next proof.
#[kani::proof]
fn two_holders_that_read_each_other_have_one_loser_in_the_first_round() {
    let first: u8 = kani::any();
    let second: u8 = kani::any();
    kani::assume(first != second);
    let mut first_state: HolderContest<u8> = HolderContest::default();
    let mut second_state: HolderContest<u8> = HolderContest::default();

    let first_does = first_state.on_answer(first, WhoAnswer::Rival(second, BEACON));
    let second_does = second_state.on_answer(second, WhoAnswer::Rival(first, BEACON));

    let first_yields = first_does == ContestAction::YieldTo(second);
    let second_yields = second_does == ContestAction::YieldTo(first);
    assert!(
        first_yields != second_yields,
        "exactly one of the two holders yields"
    );
    assert_eq!(
        first_yields,
        second < first,
        "the holder with the higher id yields"
    );
    assert!(
        first_does == ContestAction::ClaimAgain || first_yields,
        "the holder that does not yield claims again"
    );
    kani::cover!(first_yields, "the first yielding is reachable");
    kani::cover!(second_yields, "the second yielding is reachable");
}

/// A holder with the lower id claims again against a rival with a higher id a fixed number of times, and
/// then yields: the contest ends on every rule of the relay. The count restarts at no other answer
/// that says something about a rival, and after the yield the state is the start state.
#[kani::proof]
#[kani::unwind(6)]
fn a_holder_claims_again_a_fixed_number_of_times_and_then_yields() {
    let own: u8 = kani::any();
    let rival: u8 = kani::any_where(|rival: &u8| *rival > 0);
    kani::assume(own < rival);
    let mut state: HolderContest<u8> = HolderContest::default();
    let mut claims = 0;

    let ended = loop {
        let action = state.on_answer(own, WhoAnswer::Rival(rival, BEACON));
        match action {
            ContestAction::ClaimAgain => claims += 1,
            ContestAction::YieldTo(to) => break to,
            ContestAction::Stay => panic!("a rival that is read never makes the holder stay"),
        }
        assert!(
            claims <= CLAIMS_BEFORE_YIELD,
            "the holder yields after a bounded number of claims"
        );
    };

    assert_eq!(ended, rival, "the holder yields to the rival it read");
    assert_eq!(
        claims, CLAIMS_BEFORE_YIELD,
        "it claims again that many times first"
    );
    assert_eq!(
        state.on_answer(own, WhoAnswer::Ours),
        ContestAction::Stay,
        "after the yield the state is the start state"
    );
    kani::cover!(
        claims == CLAIMS_BEFORE_YIELD,
        "the full number of claims is reachable"
    );
}
