//! The wire vectors of the beacon question: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use iroh::{EndpointId, SecretKey};

use super::beacon_who::{
    BEACON_WHO_ALPN, BeaconNumber, Cause, FRAME_BYTES, WhoAnswer, answer_of, frame_of,
};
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

/// The tables of names.
const TABLES: &[Row<String>] = &[Row {
    file: "beacon-who-alpn.txt",
    text: include_str!("../../wire-vectors/beacon-who-alpn.txt"),
    value: alpn,
}];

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

/// A frame of another length names nobody, whatever it holds. 32 bytes are the frame of a release up to 0.9.6.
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
