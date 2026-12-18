//! Kani proofs of how a peer takes up the input packets of the wire.

use crate::frame::Frame;
use crate::input_queue::QUEUE_LEN;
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

    let outcome = peer_protocol::take_up(Frame::new(received), &packet);

    let count = i64::try_from(length).expect("a length is small");
    let ring = i64::try_from(QUEUE_LEN).expect("the ring length is small");
    let past_the_last = i64::from(start) + count - 1 > i64::from(i32::MAX);
    let past_the_ring = received == -1 && i64::from(start) > ring;
    let leaves_a_hole = received != -1 && i64::from(start) > i64::from(received) + 1;
    match &outcome {
        Err(Dropped::Hole) => assert!(
            leaves_a_hole,
            "only a run past the next frame leaves a hole"
        ),
        Err(Dropped::PastRing) => assert!(
            past_the_ring && !leaves_a_hole,
            "only a first packet past the input ring is refused for it"
        ),
        Err(Dropped::PastLastFrame) => {
            assert!(
                past_the_last && !leaves_a_hole && !past_the_ring,
                "only a run past the last frame is refused for it"
            );
        }
        Ok(taken) => {
            assert!(
                !leaves_a_hole && !past_the_last && !past_the_ring,
                "a taken packet leaves no hole, fits, and starts inside the ring"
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
        matches!(outcome, Err(Dropped::PastRing)),
        "a first packet past the ring"
    );
}
