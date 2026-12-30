//! The wire vectors of the beacon question: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use iroh::{EndpointId, SecretKey};

use super::beacon_who::{
    BEACON_WHO_ALPN, BeaconNumber, Cause, FRAME_BYTES, WhoAnswer, answer_of, frame_of,
};
use super::knock::{DOOR_ALPN, DoorAnswer, HolderRoom, Lane};
use crate::row::{Row, check_text_rows, hex_of};

/// The id of the member made from a fixed key.
fn member(seed: u8) -> EndpointId {
    SecretKey::from_bytes(&[seed; 32]).public()
}

/// The frame that a beacon sends is the 32 bytes of the id of its holder and the 8 bytes of its own number, one stream,
/// nothing else.
const FRAMES: &[Row<(EndpointId, BeaconNumber)>] = &[Row {
    file: "beacon-who-frame.hex",
    text: include_str!("../../wire-vectors/beacon-who-frame.hex"),
    value: || (member(5), BeaconNumber(0x0102_0304_0506_0708)),
}];

/// The name that the question is dialed with.
fn alpn() -> String {
    format!(
        "beacon-who\t{}",
        str::from_utf8(BEACON_WHO_ALPN).expect("the ALPN is text")
    )
}

/// The request of a knock is 1 byte.
const KNOCKS: &[Row<Lane>] = &[
    Row {
        file: "door-knock-as-it-is.hex",
        text: include_str!("../../wire-vectors/door-knock-as-it-is.hex"),
        value: || Lane::AsItIs,
    },
    Row {
        file: "door-knock-webrtc.hex",
        text: include_str!("../../wire-vectors/door-knock-webrtc.hex"),
        value: || Lane::WebRtc,
    },
];

#[test]
fn a_knock_is_written_as_its_fixture_and_read_back_from_it() {
    for row in KNOCKS {
        let lane = (row.value)();

        assert_eq!(
            hex_of(&lane.frame()),
            row.fixture(),
            "{}: the bytes it is written as",
            row.file
        );
        assert_eq!(Lane::of_frame(&lane.frame()), Some(lane), "{}", row.file);
    }
}

/// A request that is not 1 known byte asks for nothing.
#[test]
fn another_knock_frame_is_refused() {
    for frame in [&[][..], &[2], &[0, 0]] {
        assert_eq!(Lane::of_frame(frame), None, "{frame:?}");
    }
}

/// The answer is the 32 bytes of the id of the holder, then 1 byte of its room.
const ANSWERS: &[Row<HolderRoom>] = &[
    Row {
        file: "door-answer-free.hex",
        text: include_str!("../../wire-vectors/door-answer-free.hex"),
        value: || HolderRoom::Free,
    },
    Row {
        file: "door-answer-full.hex",
        text: include_str!("../../wire-vectors/door-answer-full.hex"),
        value: || HolderRoom::Full,
    },
];

#[test]
fn an_answer_is_written_as_its_fixture_and_read_back_from_it() {
    for row in ANSWERS {
        let answer = DoorAnswer {
            holder: member(5),
            room: (row.value)(),
        };

        assert_eq!(
            hex_of(&answer.frame()),
            row.fixture(),
            "{}: the bytes it is written as",
            row.file
        );
        assert_eq!(
            DoorAnswer::of_frame(&answer.frame()),
            Some(answer),
            "{}",
            row.file
        );
    }
}

/// A later version can add a state, and this one reads it as a holder with room.
#[test]
fn an_answer_with_a_state_that_nobody_knows_reads_as_free() {
    for state in [2, u8::MAX] {
        let mut frame = [state; 33];
        frame[..32].copy_from_slice(member(5).as_bytes());

        let answer = DoorAnswer::of_frame(&frame);

        assert_eq!(
            answer.map(|answer| answer.room),
            Some(HolderRoom::Free),
            "{state}"
        );
    }
}

#[test]
fn an_answer_of_another_length_is_no_answer() {
    let mut long = [0; 34];
    long[..32].copy_from_slice(member(5).as_bytes());
    for length in [0, 32, 34] {
        assert_eq!(DoorAnswer::of_frame(&long[..length]), None, "{length}");
    }
}

/// The name that a door is dialed with.
fn door_alpn() -> String {
    format!(
        "door\t{}",
        str::from_utf8(DOOR_ALPN).expect("the ALPN is text")
    )
}

/// The tables of names.
const TABLES: &[Row<String>] = &[
    Row {
        file: "beacon-who-alpn.txt",
        text: include_str!("../../wire-vectors/beacon-who-alpn.txt"),
        value: alpn,
    },
    Row {
        file: "door-alpn.txt",
        text: include_str!("../../wire-vectors/door-alpn.txt"),
        value: door_alpn,
    },
];

#[test]
fn a_frame_is_written_as_its_fixture_and_read_back_from_it() {
    for row in FRAMES {
        let (holder, beacon) = (row.value)();

        assert_eq!(
            hex_of(&frame_of(&holder, beacon)),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
        let frame = frame_of(&holder, beacon);
        assert_eq!(
            answer_of(&frame, member(6)),
            WhoAnswer::Rival(holder, beacon),
            "{}: another member holds it",
            row.file
        );
        assert_eq!(
            answer_of(&frame, holder),
            WhoAnswer::Ours,
            "{}: the asker holds it",
            row.file
        );
    }
}

/// A frame of another length names nobody, whatever it holds. 32 bytes are the frame of a release up to 0.12.0.
#[test]
fn a_who_frame_of_another_length_names_nobody() {
    for length in [0, 32, FRAME_BYTES - 1, FRAME_BYTES + 1] {
        assert_eq!(
            answer_of(&vec![0; length], member(6)),
            WhoAnswer::Reached(Cause::FrameWrongLength),
            "{length} bytes are not a frame"
        );
    }
}

#[test]
fn the_tables_are_written_as_their_fixtures() {
    check_text_rows(TABLES);
}
