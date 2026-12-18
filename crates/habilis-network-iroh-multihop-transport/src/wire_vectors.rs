//! The wire forms of this crate, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row names a fixture, holds its text, and builds the value from fixed inputs. `encode(value) == fixture` and
//! `decode(fixture) == value`. A row that fails prints the bytes it got: the author of a change pastes them into the file and
//! adds a line to `WIRE-CHANGES.md`. The value of a row names every field of its type, so a new field fails to compile until the row has it.

use std::net::SocketAddr;

use habilis_network_util::js_number::{JsUint, MAX_SAFE_INTEGER};
use iroh::SecretKey;
use iroh_base::EndpointAddr;

use crate::app_id::AppId;
use crate::cell::{Cell, FrameTooLong, MAX_CELL_BYTES, frame_len, frame_prefix};
use crate::destination::Destination;
use crate::link_metric::LinkMetric;
use crate::topology::{LINK_VECTOR_DOMAIN, LinkVector, signing_bytes};
use crate::underlay::FORWARD_ALPN;
use crate::{MULTIHOP_TRANSPORT_ID, UNDERLAY_KEY_DOMAIN, underlay_secret};

fn secret(seed: u8) -> SecretKey {
    SecretKey::from_bytes(&[seed; 32])
}

fn app(seed: u8) -> AppId {
    AppId::new(secret(seed).public())
}

/// One vector: the fixture file, its text, and the value that it is the wire form of, built from fixed inputs.
struct Row<Value> {
    file: &'static str,
    text: &'static str,
    value: fn() -> Value,
}

/// A fixture holds one line and a single trailing newline, and nothing else is trimmed.
fn line(text: &'static str) -> &'static str {
    text.strip_suffix('\n')
        .expect("a fixture ends with one newline")
}

fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::new();
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

fn bytes_of(hex: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    for at in (0..hex.len()).step_by(2) {
        let pair = &hex[at..at + 2];
        bytes.push(u8::from_str_radix(pair, 16).expect("a fixture is lowercase hex"));
    }
    bytes
}

const CELLS: &[Row<Cell>] = &[
    Row {
        file: "cell-hops-8.hex",
        text: include_str!("../wire-vectors/cell-hops-8.hex"),
        value: || Cell {
            dst: app(1),
            src: app(2),
            hops_left: 8,
            packet: vec![7, 8, 9],
        },
    },
    Row {
        file: "cell-hops-0-empty.hex",
        text: include_str!("../wire-vectors/cell-hops-0-empty.hex"),
        value: || Cell {
            dst: app(1),
            src: app(2),
            hops_left: 0,
            packet: Vec::new(),
        },
    },
];

#[test]
fn a_cell_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in CELLS {
        let fixture = line(text);
        let value = value();

        let written = hex_of(&postcard::to_allocvec(&value).expect("a cell serializes"));
        assert_eq!(
            written, fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );

        let read: Cell = postcard::from_bytes(&bytes_of(fixture)).expect("the fixture is a cell");
        let Cell {
            dst,
            src,
            hops_left,
            packet,
        } = read;
        let Cell {
            dst: want_dst,
            src: want_src,
            hops_left: want_hops,
            packet: want_packet,
        } = value;
        assert_eq!(dst, want_dst, "{file}: dst");
        assert_eq!(src, want_src, "{file}: src");
        assert_eq!(hops_left, want_hops, "{file}: hops_left");
        assert_eq!(packet, want_packet, "{file}: packet");
    }
}

/// The 4-byte length that goes before a cell, and the one that is refused.
const FRAMES: &[Row<usize>] = &[
    Row {
        file: "cell-frame-len-256.hex",
        text: include_str!("../wire-vectors/cell-frame-len-256.hex"),
        value: || 256,
    },
    Row {
        file: "cell-frame-len-max.hex",
        text: include_str!("../wire-vectors/cell-frame-len-max.hex"),
        value: || MAX_CELL_BYTES,
    },
];

#[test]
fn a_frame_prefix_is_four_big_endian_bytes_and_reads_back() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in FRAMES {
        let fixture = line(text);
        let len = value();

        let written = hex_of(&frame_prefix(len).expect("a length within the bound"));
        assert_eq!(
            written, fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );

        let prefix: [u8; 4] = bytes_of(fixture).try_into().expect("four bytes");
        assert_eq!(
            frame_len(prefix),
            Ok(len),
            "{file}: the prefix reads back as the length"
        );
    }
}

#[test]
fn a_prefix_past_the_bound_is_refused_both_ways() {
    let _guard = ::habilis_network_test_tracing::init();
    let past = line(include_str!("../wire-vectors/cell-frame-len-too-long.hex"));

    let prefix: [u8; 4] = bytes_of(past).try_into().expect("four bytes");

    let announced = u32::from_be_bytes(prefix);
    assert_eq!(
        frame_len(prefix),
        Err(FrameTooLong(announced)),
        "a reader refuses it"
    );
    let len = usize::try_from(announced).expect("fits on this target");
    assert_eq!(
        frame_prefix(len),
        Err(FrameTooLong(announced)),
        "a writer will not make it"
    );
}

fn vector_fields() -> (AppId, u64, EndpointAddr, Vec<(AppId, LinkMetric)>) {
    let socket: SocketAddr = "10.0.0.1:4433".parse().expect("an address");
    let underlay = EndpointAddr::new(secret(11).public()).with_ip_addr(socket);
    (
        app(1),
        1_800_000_000_000,
        underlay,
        vec![(app(2), LinkMetric::new(5)), (app(3), LinkMetric::INFINITE)],
    )
}

/// What an origin's signature covers: the domain, then the fields in postcard.
const SIGNED: &[Row<Vec<u8>>] = &[Row {
    file: "link-vector-signing-bytes.hex",
    text: include_str!("../wire-vectors/link-vector-signing-bytes.hex"),
    value: || {
        let (origin, seq, underlay, links) = vector_fields();
        signing_bytes(&origin, seq, &underlay, &links)
    },
}];

#[test]
fn the_bytes_a_link_vector_signature_covers_are_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in SIGNED {
        let fixture = line(text);

        let written = hex_of(&value());

        assert_eq!(
            written, fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );
        assert!(
            written.starts_with(&hex_of(LINK_VECTOR_DOMAIN)),
            "{file}: the domain label comes first, so a signature for anything else cannot be replayed"
        );
    }
}

/// A vector whose `seq` is one above the bound that a JSON integer holds exactly in `JavaScript`: the reader refuses it, the writer too.
const SEQ_ABOVE_BOUND: &str = include_str!("../wire-vectors/link-vector-seq-above-bound.json");

#[test]
fn a_seq_above_the_bound_is_refused_by_the_reader() {
    let _guard = ::habilis_network_test_tracing::init();
    let read: Result<LinkVector, serde_json::Error> = serde_json::from_str(line(SEQ_ABOVE_BOUND));
    let error = read.expect_err("a seq above the bound is refused");
    assert!(
        error.to_string().contains("9007199254740991"),
        "the refusal names the bound: {error}"
    );

    // No writer can make one: the seq is a `JsUint`, which holds nothing above the bound.
    let (_, _, underlay, _) = vector_fields();
    let at = LinkVector::signed(
        &secret(1),
        JsUint::saturating(u64::MAX),
        underlay,
        Vec::new(),
    );
    assert_eq!(
        at.seq.get(),
        MAX_SAFE_INTEGER,
        "the end of u64 is the bound, and the bound is written"
    );
    assert!(
        serde_json::to_string(&at).is_ok(),
        "the bound itself is written"
    );
}

/// The vector as gossip carries it: JSON, with its signature.
const VECTORS: &[Row<LinkVector>] = &[Row {
    file: "link-vector.json",
    text: include_str!("../wire-vectors/link-vector.json"),
    value: || {
        let (_, seq, underlay, links) = vector_fields();
        let links: Vec<(AppId, u32)> = links
            .into_iter()
            .map(|(id, metric)| (id, metric.get()))
            .collect();
        LinkVector::signed(&secret(1), JsUint::saturating(seq), underlay, links)
    },
}];

#[test]
fn a_link_vector_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in VECTORS {
        let fixture = line(text);
        let value = value();

        let written = serde_json::to_string(&value).expect("a vector serializes");
        assert_eq!(
            written, fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );

        let read: LinkVector = serde_json::from_str(fixture).expect("the fixture is a vector");
        let LinkVector {
            origin,
            seq,
            underlay,
            links,
            signature,
        } = read;
        let LinkVector {
            origin: want_origin,
            seq: want_seq,
            underlay: want_underlay,
            links: want_links,
            signature: want_signature,
        } = value;
        assert_eq!(origin, want_origin, "{file}: origin");
        assert_eq!(seq, want_seq, "{file}: seq");
        assert_eq!(underlay, want_underlay, "{file}: underlay");
        assert_eq!(links, want_links, "{file}: links");
        assert_eq!(signature, want_signature, "{file}: sig");
    }
}

const METRICS: &[Row<LinkMetric>] = &[
    Row {
        file: "link-metric-5.json",
        text: include_str!("../wire-vectors/link-metric-5.json"),
        value: || LinkMetric::new(5),
    },
    Row {
        file: "link-metric-infinite.json",
        text: include_str!("../wire-vectors/link-metric-infinite.json"),
        value: || LinkMetric::INFINITE,
    },
];

#[test]
fn a_link_metric_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in METRICS {
        let fixture = line(text);
        let value = value();

        let written = serde_json::to_string(&value).expect("a metric serializes");
        assert_eq!(
            written, fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );

        let read: LinkMetric = serde_json::from_str(fixture).expect("the fixture is a metric");
        assert_eq!(read.get(), value.get(), "{file}: the cost");
    }
}

/// The address that iroh holds for a peer reached by multihop: the data of a custom address.
const DESTINATIONS: &[Row<Destination>] = &[Row {
    file: "destination-app-1.hex",
    text: include_str!("../wire-vectors/destination-app-1.hex"),
    value: || Destination::new(app(1)),
}];

#[test]
fn a_destination_is_the_data_of_its_address_and_reads_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in DESTINATIONS {
        let fixture = line(text);
        let value = value();

        let address = value.encode();
        assert_eq!(
            hex_of(address.data()),
            fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );
        assert_eq!(
            address.id(),
            MULTIHOP_TRANSPORT_ID,
            "{file}: the transport id of the address"
        );

        let read = Destination::decode(&iroh_base::CustomAddr::from_parts(
            MULTIHOP_TRANSPORT_ID,
            &bytes_of(fixture),
        ));
        assert_eq!(
            read,
            Some(value),
            "{file}: the data reads back as the destination"
        );
    }
}

/// The key of the underlay endpoint that a peer derives from its application key.
const UNDERLAYS: &[Row<[u8; 32]>] = &[Row {
    file: "underlay-secret-app-1.hex",
    text: include_str!("../wire-vectors/underlay-secret-app-1.hex"),
    value: || underlay_secret(&secret(1)).to_bytes(),
}];

#[test]
fn the_underlay_key_of_a_peer_is_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in UNDERLAYS {
        assert_eq!(
            hex_of(&value()),
            line(text),
            "{file}: the key every peer derives alike, to paste into the fixture"
        );
    }
}

/// The constants that two peers must share, one line each.
const CONSTANTS: &[Row<String>] = &[Row {
    file: "constants.txt",
    text: include_str!("../wire-vectors/constants.txt"),
    value: || {
        format!(
            "FORWARD_ALPN\t{}\nLINK_VECTOR_DOMAIN\t{}\nUNDERLAY_KEY_DOMAIN\t{UNDERLAY_KEY_DOMAIN}",
            String::from_utf8_lossy(FORWARD_ALPN),
            hex_of(LINK_VECTOR_DOMAIN),
        )
    },
}];

#[test]
fn the_constants_of_the_wire_are_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in CONSTANTS {
        assert_eq!(
            value(),
            line(text),
            "{file}: the text it is written as, to paste into the fixture"
        );
    }
}
