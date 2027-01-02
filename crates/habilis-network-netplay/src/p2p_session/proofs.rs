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

/// No frame number makes the list panic, up to the last frame that an `i32` holds, at the interval that the session
/// uses. The ring has four frames, so that the list has at most two.
#[kani::proof]
#[kani::unwind(4)]
fn the_frames_due_for_a_checksum_never_overflow() {
    let confirmed: i32 = kani::any();
    let published: i32 = kani::any();

    let due = p2p_session::checksums_due(
        Frame::new(confirmed),
        Frame::new(published),
        p2p_session::CHECKSUM_EVERY,
        4,
    );

    for frame in &due {
        assert!(
            frame.get() > published && frame.get() <= confirmed,
            "a due frame is past what was handled, and it is confirmed"
        );
    }
    kani::cover!(
        confirmed == i32::MAX && due.len() == 1,
        "the last multiple before the end of the range is due"
    );
    kani::cover!(
        published > i32::MAX - 4 && due.is_empty(),
        "no multiple is left"
    );
}

/// The frames due for a checksum are the multiples of the interval past what was handled and at or below the confirmed frame, oldest first, each
/// once, and the last of them is the highest multiple that is confirmed: no call that confirms several frames skips one.
#[kani::proof]
#[kani::unwind(24)]
fn the_frames_due_for_a_checksum_are_every_multiple_past_the_last_handled() {
    let confirmed: i32 = kani::any_where(|frame: &i32| *frame >= -1 && *frame < 20);
    let published: i32 = kani::any_where(|frame: &i32| *frame >= -1 && *frame < 20);
    let every: i32 = kani::any_where(|every: &i32| *every >= 3 && *every <= 4);

    // A ring of four frames, so that the clamp to the ring is reached by a domain of twenty frames: removing it goes red.
    let ring = 4usize;
    let due = p2p_session::checksums_due(Frame::new(confirmed), Frame::new(published), every, ring);

    let mut previous: Option<i32> = None;
    for frame in &due {
        assert!(
            frame.get() % every == 0,
            "a due frame is a multiple of the interval"
        );
        assert!(
            frame.get() >= 0 && frame.get() <= confirmed,
            "and is a confirmed frame"
        );
        assert!(frame.get() > published, "and is past what was handled");
        assert!(
            i64::from(frame.get()) > i64::from(confirmed) - i64::try_from(ring).expect("small"),
            "and is within the last ring of frames"
        );
        if let Some(before) = previous {
            assert_eq!(
                frame.get(),
                before + every,
                "one multiple after another, none skipped"
            );
        }
        previous = Some(frame.get());
    }
    if let Some(last) = due.last() {
        assert!(
            confirmed - last.get() < every,
            "the last is the highest multiple that is confirmed"
        );
    } else if confirmed >= 0 {
        assert!(
            confirmed - confirmed % every <= published
                || i64::from(confirmed - confirmed % every)
                    <= i64::from(confirmed) - i64::try_from(ring).expect("small"),
            "nothing is due only when the highest multiple was handled already, or has left the ring"
        );
    }
    if let Some(first) = due.first() {
        let after =
            i64::from(published).max(i64::from(confirmed) - i64::try_from(ring).expect("small"));
        assert!(
            i64::from(first.get()) - i64::from(every) <= after,
            "the first is the first multiple past what was handled and the ring"
        );
    }
    kani::cover!(due.len() >= 2, "a call that passes two multiples");
    kani::cover!(
        due.is_empty() && confirmed >= 0,
        "a frame is confirmed and nothing is due"
    );
    kani::cover!(confirmed == -1, "nothing is confirmed");
}
