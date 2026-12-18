//! The wire vectors of the stream: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use crate::row::Row;
use crate::{STREAM_ALPN, code};

/// The name that a stream is dialed with, and the codes with which a producer closes a connection to say why it has no stream:
/// the reader maps each code to a refusal.
fn alpn_and_close_codes() -> String {
    let alpn = str::from_utf8(STREAM_ALPN).expect("the ALPN is text");
    format!(
        "alpn\t{alpn}\ndone\t{}\nunknown\t{}\ntaken\t{}\nrelay-refused\t{}\nabandoned\t{}",
        code::DONE,
        code::UNKNOWN,
        code::TAKEN,
        code::RELAY_REFUSED,
        code::ABANDONED
    )
}

/// The tables of names and codes.
const TABLES: &[Row<String>] = &[Row {
    file: "stream-alpn-and-close-codes.txt",
    text: include_str!("../wire-vectors/stream-alpn-and-close-codes.txt"),
    value: alpn_and_close_codes,
}];

#[test]
fn the_tables_are_written_as_their_fixtures() {
    for row in TABLES {
        assert_eq!(
            (row.value)(),
            row.fixture(),
            "{}: the text it is written as, to paste into the fixture",
            row.file
        );
    }
}
