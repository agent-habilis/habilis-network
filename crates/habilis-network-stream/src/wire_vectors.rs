//! The wire vectors of the stream: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use crate::{STREAM_ALPN, code};

/// The name that a stream is dialed with, and the codes with which a producer closes a connection to say why it has no stream: the
/// reader maps each code to a refusal.
#[test]
fn the_stream_alpn_and_close_codes_are_the_fixture() {
    let alpn = str::from_utf8(STREAM_ALPN).expect("the ALPN is text");
    let table = format!(
        "alpn\t{alpn}\ndone\t{}\nunknown\t{}\ntaken\t{}\nrelay-refused\t{}\nabandoned\t{}\n",
        code::DONE,
        code::UNKNOWN,
        code::TAKEN,
        code::RELAY_REFUSED,
        code::ABANDONED
    );

    assert_eq!(
        table,
        include_str!("../wire-vectors/stream-alpn-and-close-codes.txt"),
        "the table differs from wire-vectors/stream-alpn-and-close-codes.txt"
    );
}
