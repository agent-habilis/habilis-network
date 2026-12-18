//! Kani proofs of what the live peers confirm.

use crate::frame::Frame;
use crate::p2p_session::{self, Confirmation};

/// The frame that a peer has input through, or none before its first input.
fn any_through() -> Option<Frame> {
    if kani::any() {
        Some(Frame::new(kani::any_where(|number: &i32| *number >= 0)))
    } else {
        None
    }
}

/// The live peers confirm the lowest frame that they all have input through, nothing as long as one has
/// none, and everything when none is live; whatever is confirmed is at or below every peer's frame and is
/// one that a peer has.
#[kani::proof]
#[kani::unwind(5)]
fn the_peers_confirm_the_lowest_frame_all_of_them_have() {
    let length: usize = kani::any_where(|length: &usize| *length <= 3);
    let received: [Option<Frame>; 3] = [any_through(), any_through(), any_through()];
    let live = &received[..length];

    let confirmed = p2p_session::confirmation(live.iter().copied());

    let some_without_input = live.iter().any(Option::is_none);
    match confirmed {
        Confirmation::Everyone => {
            assert_eq!(length, 0, "everyone is confirmed only with no live peer");
        }
        Confirmation::Nothing => assert!(
            some_without_input,
            "nothing is confirmed only while a peer has no input"
        ),
        Confirmation::Through(frame) => {
            assert!(
                !some_without_input && length > 0,
                "a frame needs every live peer to have input"
            );
            let mut held_by_a_peer = false;
            for held in live {
                let Some(through) = held else {
                    continue;
                };
                assert!(
                    frame <= *through,
                    "the confirmed frame is at or below every peer's"
                );
                held_by_a_peer |= frame == *through;
            }
            assert!(held_by_a_peer, "the confirmed frame is one that a peer has");
        }
    }
    kani::cover!(
        matches!(confirmed, Confirmation::Through(_)) && length == 3,
        "three peers confirm a frame"
    );
    kani::cover!(
        confirmed == Confirmation::Nothing && length > 1,
        "one of several peers has no input"
    );
    kani::cover!(confirmed == Confirmation::Everyone, "no live peer");
}
