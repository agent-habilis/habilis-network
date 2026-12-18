//! The wire vectors of the blob plane: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use super::wire::{self, REQUEST_LEN};
use super::{
    BLOB_ALPN, BlobDigest, DONE, DONE_REASON, REFUSED, REFUSED_REASON, RELAY_REFUSED_CODE,
    TOO_SLOW, TOO_SLOW_REASON,
};
use crate::protocol::crypto::TicketSecret;
use crate::transport::payload_path::RELAY_REFUSED_CLOSE_REASON;

/// The bytes of a hex fixture: one line of lowercase hex.
fn bytes_of(fixture: &str) -> Vec<u8> {
    let hex = fixture.trim_end();
    assert_eq!(
        hex,
        hex.to_lowercase(),
        "a fixture of bytes is lowercase hex"
    );
    assert_eq!(hex.len() % 2, 0, "a fixture of bytes has whole bytes");
    let starts = (0..hex.len()).step_by(2);
    let pairs: Vec<&str> = starts.map(|at| &hex[at..at + 2]).collect();
    pairs
        .iter()
        .map(|pair| u8::from_str_radix(pair, 16).expect("a fixture of bytes is hex"))
        .collect()
}

/// The request that opens the fetch stream: the hash of the blob, then the token, 64 bytes, and nothing else.
#[test]
fn the_blob_request_is_the_hash_then_the_token() {
    let hash = BlobDigest::from([0x11; 32]);
    let token = TicketSecret::from([0x22; 32]);
    let fixture = bytes_of(include_str!("../../wire-vectors/blob-request.hex"));

    let encoded = wire::encode_request(&hash, &token);

    assert_eq!(
        encoded.as_slice(),
        fixture.as_slice(),
        "the request differs from wire-vectors/blob-request.hex"
    );
    let request: [u8; REQUEST_LEN] = fixture.try_into().expect("a request has 64 bytes");
    let (decoded_hash, decoded_token) = wire::decode_request(&request);
    assert_eq!(decoded_hash, hash, "the fixture holds another hash");
    assert_eq!(
        decoded_token.as_bytes(),
        token.as_bytes(),
        "the fixture holds another token"
    );
}

/// The answer that opens the stream of the producer: the size of the file as eight bytes, little endian.
#[test]
fn the_blob_size_answer_is_eight_bytes_little_endian() {
    let size = 0x0102_0304_0506_0708_u64;
    let fixture = bytes_of(include_str!("../../wire-vectors/blob-size-answer.hex"));

    assert_eq!(
        wire::encode_size(size).as_slice(),
        fixture.as_slice(),
        "the size answer differs from wire-vectors/blob-size-answer.hex"
    );
    let bytes: [u8; 8] = fixture.try_into().expect("a size is 8 bytes");
    assert_eq!(
        wire::decode_size(bytes),
        size,
        "the fixture holds another size"
    );
}

/// The name that a fetch dials and a router accepts.
#[test]
fn the_blob_alpn_is_the_fixture() {
    let text = str::from_utf8(BLOB_ALPN).expect("the ALPN is text");

    assert_eq!(
        format!("blob\t{text}\n"),
        include_str!("../../wire-vectors/blob-alpn.txt"),
        "the blob ALPN differs from wire-vectors/blob-alpn.txt"
    );
}

/// The codes and the reasons with which the connection of a fetch closes: the code is what a consumer reads.
#[test]
fn the_blob_close_codes_are_the_fixture() {
    let codes: [(&str, u32, &[u8]); 4] = [
        ("done", DONE, DONE_REASON),
        ("refused", REFUSED, REFUSED_REASON),
        (
            "relay-refused",
            RELAY_REFUSED_CODE,
            RELAY_REFUSED_CLOSE_REASON,
        ),
        ("too-slow", TOO_SLOW, TOO_SLOW_REASON),
    ];
    let lines: Vec<String> = codes
        .iter()
        .map(|(name, code, reason)| {
            let text = str::from_utf8(reason).expect("a reason is text");
            format!("{name}\t{code}\t{text}\n")
        })
        .collect();

    assert_eq!(
        lines.concat(),
        include_str!("../../wire-vectors/blob-close-codes.txt"),
        "the close codes differ from wire-vectors/blob-close-codes.txt"
    );
}
