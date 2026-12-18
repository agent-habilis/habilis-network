//! The wire vectors of the stream hash and the header that opens a stream: the fixtures are in `wire-vectors/` of the crate.

use habilis_network::iroh::{EndpointAddr, SecretKey, TransportAddr};
use habilis_network::protocol::{LookupOpts, TransportPolicy};

use super::{ID_LEN, SECRET_LEN, StreamHash, StreamId, StreamSecret};
use crate::row::{Row, hex_of};

/// The hash of the fixtures: a loopback address of a fixed key, the loopback lookups, `UDP`, `WebRTC` and the relay for payload, and an
/// id and a secret of fixed bytes.
fn hash() -> StreamHash {
    let id = SecretKey::from_bytes(&[7; 32]).public();
    let policy = TransportPolicy::default().udp(true).webrtc(true);
    let transport: TransportPolicy = policy.multihop(false).relay_transport(true);
    StreamHash {
        address: EndpointAddr::from_parts(
            id,
            [TransportAddr::Ip(
                "127.0.0.1:4433".parse().expect("socket addr"),
            )],
        ),
        lookups: LookupOpts::loopback(),
        transport,
        id: StreamId::from([1; ID_LEN]),
        secret: StreamSecret::from([2; SECRET_LEN]),
    }
}

/// The text that a producer hands to a reader: base58check, written by `encode`.
const HASHES: &[Row<StreamHash>] = &[Row {
    file: "stream-hash.txt",
    text: include_str!("../../wire-vectors/stream-hash.txt"),
    value: hash,
}];

/// The 48 bytes that open a stream: the id, then the secret, and nothing else.
const HEADERS: &[Row<StreamHash>] = &[Row {
    file: "stream-open-header.hex",
    text: include_str!("../../wire-vectors/stream-open-header.hex"),
    value: hash,
}];

#[test]
fn a_hash_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in HASHES {
        let value = (row.value)();

        assert_eq!(
            value.encode(),
            row.fixture(),
            "{}: the text it is written as, to paste into the fixture",
            row.file
        );
        let StreamHash {
            address,
            lookups,
            transport,
            id,
            secret,
        } = StreamHash::decode(row.fixture()).expect("the fixture is a hash");
        let StreamHash {
            address: want_address,
            lookups: want_lookups,
            transport: want_transport,
            id: want_id,
            secret: want_secret,
        } = value;
        assert_eq!(address, want_address, "{}: address", row.file);
        assert_eq!(lookups, want_lookups, "{}: lookups", row.file);
        assert_eq!(transport, want_transport, "{}: transport", row.file);
        assert_eq!(id, want_id, "{}: id", row.file);
        assert_eq!(
            secret.as_bytes(),
            want_secret.as_bytes(),
            "{}: secret",
            row.file
        );
    }
}

#[test]
fn a_header_is_written_as_its_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for row in HEADERS {
        let value: StreamHash = (row.value)();
        let header = value.header_bytes();

        assert_eq!(
            hex_of(header.as_slice()),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
    }
}
