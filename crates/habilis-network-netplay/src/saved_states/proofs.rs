//! Kani proofs of the rollback window: a trace over the model of the ring in `saved_states`, not of
//! `Sync::adjust_simulation`, which runs it with the rest of the session.

use std::num::NonZeroUsize;

use crate::frame::Frame;
use crate::saved_states;

/// The prediction window of the proofs, so the ring holds three cells.
const MAX_PREDICTION: usize = 1;
/// The window as a frame count, the type the frames of the proof have.
const WINDOW: i32 = 1;
const CELLS: usize = MAX_PREDICTION + 2;
/// The cells of the ring as the type that `place` takes: a ring is never empty.
const RING: NonZeroUsize = NonZeroUsize::MIN.saturating_add(MAX_PREDICTION + 1);

/// Saving the frames in order, with a rollback at any step that saves the last few frames again: no
/// frame is held by two cells, a re-save reuses the cell it had without moving the ring, and every
/// frame from the oldest the window reaches to the newest can still be loaded.
#[kani::proof]
#[kani::unwind(6)]
fn the_window_holds_every_frame_it_reaches_once_and_a_re_save_reuses_its_cell() {
    let mut frames = [Frame::NULL; CELLS];
    let mut head = 0usize;
    let rollback_at: i32 = kani::any_where(|step: &i32| *step >= 0 && *step < 4);
    let back: i32 = kani::any_where(|back: &i32| *back >= 0 && *back <= WINDOW);

    for current in 0..4i32 {
        // A rollback to `from` saves the frames from there up to the current one again.
        let from = if current == rollback_at {
            (current - back).max(0)
        } else {
            current
        };
        for step in 0..=WINDOW {
            let frame = from + step;
            if frame > current {
                continue;
            }
            let held_before = frames.iter().position(|held| *held == Frame::new(frame));

            let (slot, next_head) =
                saved_states::place(frames.iter().copied(), RING, head, Frame::new(frame));
            frames[slot] = Frame::new(frame);

            match held_before {
                Some(held) => {
                    assert_eq!(slot, held, "a re-save reuses the cell it had");
                    assert_eq!(next_head, head, "a re-save does not move the ring");
                }
                None => assert_eq!(slot, head, "a new frame goes to the next free cell"),
            }
            head = next_head;
            let mut holders = 0;
            for held in frames {
                holders += usize::from(held == Frame::new(frame));
            }
            assert_eq!(holders, 1, "one cell holds the frame");
        }

        for step in 0..=WINDOW + 1 {
            let frame = current - step;
            if frame >= 0 {
                assert!(
                    frames.contains(&Frame::new(frame)),
                    "a frame the window reaches can be loaded"
                );
            }
        }
    }
    kani::cover!(rollback_at == 2 && back == 1, "a rollback of one frame");
    kani::cover!(
        !frames.contains(&Frame::new(0)),
        "the oldest frame has aged out"
    );
    kani::cover!(head != 0, "the ring is partway round");
}

/// The null frame is never found: it gets a fresh cell, however many cells hold no frame.
#[kani::proof]
fn the_null_frame_takes_the_next_cell_and_is_never_matched() {
    let frames = [Frame::NULL; CELLS];
    let head: usize = kani::any_where(|head: &usize| *head < CELLS);

    let (slot, next_head) = saved_states::place(frames.iter().copied(), RING, head, Frame::NULL);

    assert_eq!(slot, head, "the null frame goes to the next free cell");
    assert_eq!(next_head, (head + 1) % CELLS, "the ring moves on");
    kani::cover!(head == CELLS - 1, "the ring wraps");
    kani::cover!(head == 0, "the ring starts");
}
