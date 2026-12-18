//! The wire vectors of the beacon question: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use iroh::{EndpointId, SecretKey};

use super::beacon_who::{BEACON_WHO_ALPN, Cause, WhoAnswer, answer_of, frame_of};

/// The id of the member made from a fixed key.
fn member(seed: u8) -> EndpointId {
    SecretKey::from_bytes(&[seed; 32]).public()
}

/// The frame that a beacon sends is the 32 bytes of the id of its holder, one stream, nothing else.
#[test]
fn the_who_frame_is_the_id_of_the_holder() {
    let holder = member(5);
    let fixture = include_str!("../../wire-vectors/beacon-who-frame.hex").trim_end();
    let hex: Vec<String> = frame_of(&holder)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();

    assert_eq!(
        hex.concat(),
        fixture,
        "the frame differs from wire-vectors/beacon-who-frame.hex"
    );
    let bytes: Vec<u8> = frame_of(&holder).to_vec();
    assert_eq!(
        answer_of(bytes.clone(), member(6)),
        WhoAnswer::Rival(holder),
        "another member holds it"
    );
    assert_eq!(
        answer_of(bytes, holder),
        WhoAnswer::Ours,
        "the asker holds it"
    );
}

/// A frame that is not 32 bytes is no id, whatever it holds.
#[test]
fn a_who_frame_of_another_length_is_no_id() {
    assert_eq!(
        answer_of(vec![0; 31], member(6)),
        WhoAnswer::Reached(Cause::FrameNot32Bytes),
        "31 bytes are not an id"
    );
    assert_eq!(
        answer_of(vec![0; 33], member(6)),
        WhoAnswer::Reached(Cause::FrameNot32Bytes),
        "33 bytes are not an id"
    );
}

/// The name that the question is dialed with.
#[test]
fn the_who_alpn_is_the_fixture() {
    let text = str::from_utf8(BEACON_WHO_ALPN).expect("the ALPN is text");

    assert_eq!(
        format!("beacon-who\t{text}\n"),
        include_str!("../../wire-vectors/beacon-who-alpn.txt"),
        "the ALPN differs from wire-vectors/beacon-who-alpn.txt"
    );
}
