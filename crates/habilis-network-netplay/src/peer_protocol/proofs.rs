//! Kani proofs of how a peer takes up the input packets of the wire.

use crate::frame::Frame;
use crate::peer_protocol::{self, Dropped};
use crate::transport::InputPacket;

/// Any input packet of any frame, with up to two inputs, reaches a peer with input through any
/// frame: nothing panics, and what is taken up is the run of frames after the last one received, one
/// after the other with no hole, none negative; a packet that would leave a hole or run past the last
/// frame is refused for that reason, and one that is all old is taken up as nothing.
#[kani::proof]
#[kani::unwind(4)]
fn an_input_packet_of_any_frame_takes_up_contiguous_frames_after_the_last_received() {
    let received: i32 = kani::any_where(|number: &i32| *number >= -1);
    let start: i32 = kani::any_where(|number: &i32| *number >= 0);
    let length: usize = kani::any_where(|length: &usize| *length <= 2);
    let inputs: [u8; 2] = [kani::any(), kani::any()];
    let packet = InputPacket {
        start_frame: Frame::new(start),
        ack_frame: None,
        inputs: inputs[..length].to_vec(),
    };

    let delay: usize = kani::any_where(|delay: &usize| *delay < 8);
    let outcome = peer_protocol::take_up(Frame::new(received), &packet, delay);

    let count = i64::try_from(length).expect("a length is small");
    let delay_frames = i64::try_from(delay).expect("the delay is small");
    let past_the_last = i64::from(start) + count - 1 > i64::from(i32::MAX);
    let past_the_delay = received == -1 && i64::from(start) > delay_frames;
    let leaves_a_hole = received != -1 && i64::from(start) > i64::from(received) + 1;
    match &outcome {
        Err(Dropped::Hole) => assert!(
            leaves_a_hole,
            "only a run past the next frame leaves a hole"
        ),
        Err(Dropped::PastDelay) => assert!(
            past_the_delay && !leaves_a_hole,
            "only a first packet past the input delay is refused for it"
        ),
        Err(Dropped::PastLastFrame) => {
            assert!(
                past_the_last && !leaves_a_hole && !past_the_delay,
                "only a run past the last frame is refused for it"
            );
        }
        Ok(taken) => {
            assert!(
                !leaves_a_hole && !past_the_last && !past_the_delay,
                "a taken packet leaves no hole, fits, and a first one starts at or before the delay"
            );
            let mut previous = i64::from(received);
            for (frame, _) in taken {
                let number = i64::from(frame.get());
                assert!(number >= 0, "a frame is not negative");
                assert!(
                    number > i64::from(received),
                    "only a frame not received yet is taken up"
                );
                if previous != i64::from(received) {
                    assert_eq!(number, previous + 1, "the frames follow one another");
                }
                previous = number;
            }
            if let Some((first, _)) = taken.first()
                && received != -1
            {
                assert_eq!(
                    i64::from(first.get()),
                    i64::from(received) + 1,
                    "after the first packet the run starts at the next frame"
                );
            }
        }
    }
    kani::cover!(
        matches!(&outcome, Ok(taken) if taken.len() == 2),
        "a run of two frames"
    );
    kani::cover!(
        matches!(&outcome, Ok(taken) if taken.is_empty()) && length > 0,
        "a packet that is all old"
    );
    kani::cover!(
        matches!(&outcome, Ok(taken) if !taken.is_empty()) && received == -1,
        "the first packet"
    );
    kani::cover!(matches!(outcome, Err(Dropped::Hole)), "a hole");
    kani::cover!(
        matches!(outcome, Err(Dropped::PastLastFrame)),
        "a run past the last frame"
    );
    kani::cover!(
        matches!(outcome, Err(Dropped::PastDelay)),
        "a first packet past the delay"
    );
}
