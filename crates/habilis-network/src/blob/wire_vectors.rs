//! The wire vectors of the blob plane: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use super::wire::{self, REQUEST_LEN};
use super::{
    BLOB_ALPN, BlobDigest, BlobTicket, DONE, DONE_REASON, REFUSED, REFUSED_REASON,
    RELAY_REFUSED_CODE, TOO_SLOW, TOO_SLOW_REASON,
};
use iroh::{EndpointAddr, SecretKey};

use super::{HASH_LEN, SECRET_LEN};
use crate::protocol::crypto::TicketSecret;
use crate::protocol::meshes::LookupOpts;
use crate::row::{Row, bytes_of, check_text_rows, hex_of};
use crate::transport::PayloadPath;
use crate::transport::payload_path::RELAY_REFUSED_CLOSE_REASON;

/// The hash of a blob and the token that opens its fetch.
struct Request {
    hash: BlobDigest,
    token: TicketSecret,
}

/// The request that opens the fetch stream: the hash of the blob, then the token, 64 bytes, and nothing else.
const REQUESTS: &[Row<Request>] = &[Row {
    file: "blob-request.hex",
    text: include_str!("../../wire-vectors/blob-request.hex"),
    value: || Request {
        hash: BlobDigest::from([0x11; 32]),
        token: TicketSecret::from([0x22; 32]),
    },
}];

/// The answer that opens the stream of the producer: the size of the file as eight bytes, little endian.
const SIZES: &[Row<u64>] = &[Row {
    file: "blob-size-answer.hex",
    text: include_str!("../../wire-vectors/blob-size-answer.hex"),
    value: || 0x0102_0304_0506_0708,
}];

/// The name that a fetch dials and a router accepts.
fn alpn() -> String {
    format!(
        "blob\t{}",
        str::from_utf8(BLOB_ALPN).expect("the ALPN is text")
    )
}

/// The codes and the reasons with which the connection of a fetch closes: the code is what a consumer reads.
fn close_codes() -> String {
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
            format!(
                "{name}\t{code}\t{}",
                str::from_utf8(reason).expect("a reason is text")
            )
        })
        .collect();
    lines.join("\n")
}

/// The tables of names and codes.
const TABLES: &[Row<String>] = &[
    Row {
        file: "blob-alpn.txt",
        text: include_str!("../../wire-vectors/blob-alpn.txt"),
        value: alpn,
    },
    Row {
        file: "blob-close-codes.txt",
        text: include_str!("../../wire-vectors/blob-close-codes.txt"),
        value: close_codes,
    },
];

/// The ticket of the fixture: a loopback address of a fixed key, a secret and a hash of fixed bytes, a size, the public lookups,
/// and the relay allowed for payload.
fn golden_ticket() -> BlobTicket {
    let id = SecretKey::from_bytes(&[3; 32]).public();
    let address = EndpointAddr::new(id).with_ip_addr(
        "127.0.0.1:4242"
            .parse()
            .expect("a literal loopback address parses"),
    );
    BlobTicket {
        address,
        secret: TicketSecret::from([9u8; SECRET_LEN]),
        sha256: BlobDigest::from([7u8; HASH_LEN]),
        size: 1_234_567,
        lookups: LookupOpts::public_preset(),
        password: false,
        relay_transport: PayloadPath::RelayAllowed,
    }
}

/// The ticket that a producer hands to a consumer: the text of base58check, written by `encode`.
const TICKETS: &[Row<BlobTicket>] = &[Row {
    file: "blob-ticket.txt",
    text: include_str!("../../wire-vectors/blob-ticket.txt"),
    value: golden_ticket,
}];

#[test]
fn a_request_is_written_as_its_fixture_and_read_back_from_it() {
    for row in REQUESTS {
        let Request { hash, token } = (row.value)();

        let written = wire::encode_request(&hash, &token);
        assert_eq!(
            hex_of(written.as_slice()),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );

        let request: [u8; REQUEST_LEN] = bytes_of(row.fixture())
            .try_into()
            .expect("a request has 64 bytes");
        let (read_hash, read_token) = wire::decode_request(&request);
        assert_eq!(read_hash, hash, "{}: hash", row.file);
        assert_eq!(
            read_token.as_bytes(),
            token.as_bytes(),
            "{}: token",
            row.file
        );
    }
}

#[test]
fn a_size_answer_is_written_as_its_fixture_and_read_back_from_it() {
    for row in SIZES {
        let size = (row.value)();

        assert_eq!(
            hex_of(&wire::encode_size(size)),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
        let bytes: [u8; 8] = bytes_of(row.fixture())
            .try_into()
            .expect("a size is 8 bytes");
        assert_eq!(wire::decode_size(bytes), size, "{}: size", row.file);
    }
}

#[test]
fn the_tables_are_written_as_their_fixtures() {
    check_text_rows(TABLES);
}

#[test]
fn a_ticket_is_written_as_its_fixture_and_read_back_from_it() {
    for row in TICKETS {
        let ticket = (row.value)();

        assert_eq!(
            ticket.encode(),
            row.fixture(),
            "{}: the text it is written as, to paste into the fixture",
            row.file
        );
        let BlobTicket {
            address,
            secret,
            sha256,
            size,
            lookups,
            password,
            relay_transport,
        } = BlobTicket::decode(row.fixture()).expect("the fixture is a ticket");
        let BlobTicket {
            address: want_address,
            secret: want_secret,
            sha256: want_sha256,
            size: want_size,
            lookups: want_lookups,
            password: want_password,
            relay_transport: want_relay_transport,
        } = ticket;
        assert_eq!(address, want_address, "{}: address", row.file);
        assert_eq!(
            secret.as_bytes(),
            want_secret.as_bytes(),
            "{}: secret",
            row.file
        );
        assert_eq!(sha256, want_sha256, "{}: sha256", row.file);
        assert_eq!(size, want_size, "{}: size", row.file);
        assert_eq!(lookups, want_lookups, "{}: lookups", row.file);
        assert_eq!(password, want_password, "{}: password", row.file);
        assert_eq!(
            relay_transport, want_relay_transport,
            "{}: relay_transport",
            row.file
        );
    }
}
