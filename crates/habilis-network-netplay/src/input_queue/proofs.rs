//! Kani proofs of the input queue, over a ring of four frames.

use std::iter::Enumerate;
use std::slice;

use crate::config::Config;
use crate::frame::Frame;
use crate::input_queue::InputQueue;

/// A game whose input is a byte, so a proof has little to carry.
#[derive(Clone)]
struct Byte;

impl Config for Byte {
    type Input = u8;
    type State = u8;
    type Address = u8;
}

/// The ring of the proofs: four frames.
const LEN: usize = 4;

type Queue = InputQueue<Byte, LEN>;

/// The first input of a queue can carry any frame number, because a peer sends the one it likes. It is
/// filed at its own frame plus the delay, after a filler for each frame before it, or dropped: never
/// more than a ring of turns, and never past the ring.
#[kani::proof]
#[kani::unwind(8)]
fn a_first_input_at_any_frame_is_filed_within_the_ring_or_dropped() {
    let number: i32 = kani::any_where(|number: &i32| *number >= 0);
    let delay: usize = kani::any_where(|delay: &usize| *delay <= 3);
    let input: u8 = kani::any();
    let mut queue = Queue::new();
    queue.set_frame_delay(delay);

    let filed = queue.add_input(Frame::new(number), input);

    let target = i64::from(number) + i64::try_from(delay).expect("a delay is small");
    if filed == Frame::NULL {
        assert!(
            target > i64::try_from(LEN).expect("the ring length is small"),
            "only a gap wider than the ring is dropped"
        );
        assert_eq!(queue.length, 0, "a dropped input leaves the ring empty");
    } else {
        assert_eq!(
            i64::from(filed.get()),
            target,
            "the input is filed at its frame plus the delay"
        );
        assert!(
            queue.length <= LEN,
            "the ring never holds more than its length"
        );
        assert_eq!(
            queue.last_added_frame(),
            filed,
            "the last frame added is the one filed"
        );
        assert_eq!(
            queue.confirmed(filed),
            Some(input),
            "the input that was filed is the confirmed one for its frame"
        );
    }
    kani::cover!(filed == Frame::NULL, "a first frame past the ring");
    kani::cover!(
        filed != Frame::NULL && number > 0,
        "a first frame after a filler"
    );
    kani::cover!(filed != Frame::NULL && queue.length == LEN, "a full ring");
}

/// Consecutive inputs from any first frame: the ring holds the last frames in order, each one confirmed
/// with the input that was added for it, the older ones aging out, and a frame before the ring is not
/// known.
#[kani::proof]
#[kani::unwind(10)]
fn consecutive_inputs_are_confirmed_as_added_until_they_age_out_of_the_ring() {
    let first: i32 = kani::any_where(|number: &i32| (0..=2).contains(number));
    let inputs: [u8; 5] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    let mut queue = Queue::new();

    let mut frame = first;
    for input in inputs {
        let filed = queue.add_input(Frame::new(frame), input);
        assert_eq!(
            filed,
            Frame::new(frame),
            "an input in order is filed at its frame"
        );
        frame += 1;
    }

    let last = first + 4;
    assert_eq!(
        queue.last_added_frame(),
        Frame::new(last),
        "the last frame added is the last frame"
    );
    assert_eq!(
        queue.length,
        (usize::try_from(last).expect("a frame is not negative") + 1).min(LEN),
        "the ring holds the frames so far, up to its length"
    );
    let indexed_inputs: Enumerate<slice::Iter<'_, u8>> = inputs.iter().enumerate();
    for (offset, input) in indexed_inputs {
        let number = first + i32::try_from(offset).expect("an offset is small");
        let live = last - number < i32::try_from(LEN).expect("the ring length is small");
        assert_eq!(
            queue.confirmed(Frame::new(number)),
            live.then_some(*input),
            "a frame in the ring is confirmed as added, and one that aged out is not known"
        );
    }
    assert_eq!(
        queue.confirmed(Frame::new(last + 1)),
        None,
        "a frame not added yet is not known"
    );
    kani::cover!(first == 2, "the ring wraps");
    kani::cover!(first == 0, "the ring does not wrap");
    kani::cover!(
        queue.confirmed(Frame::new(first)).is_none(),
        "the first frame has aged out"
    );
}
