//! The wire forms of this crate, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row names a fixture, holds its text, and builds the value from fixed inputs. A row that fails prints the text it got, to paste into the
//! fixture, with a line in `WIRE-CHANGES.md`.

use iroh_base::{EndpointId, SecretKey};

use crate::{
    DATA_CHANNEL_LABEL, MAX_ENVELOPE_BYTES, SIGNAL_VERSION, SignalEnvelope, WEBRTC_TRANSPORT_ID,
    custom_addr, parse_custom_addr,
};

fn endpoint() -> EndpointId {
    SecretKey::from_bytes(&[1u8; 32]).public()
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

/// The signalling messages as they go over a stream or an HTTP body.
const ENVELOPES: &[Row<SignalEnvelope>] = &[
    Row {
        file: "signal-envelope-offer.json",
        text: include_str!("../wire-vectors/signal-envelope-offer.json"),
        value: || SignalEnvelope::offer(endpoint(), "v=0 offer"),
    },
    Row {
        file: "signal-envelope-answer.json",
        text: include_str!("../wire-vectors/signal-envelope-answer.json"),
        value: || SignalEnvelope::answer(endpoint(), "v=0 answer"),
    },
    Row {
        file: "signal-envelope-error.json",
        text: include_str!("../wire-vectors/signal-envelope-error.json"),
        value: || SignalEnvelope::error("no route"),
    },
];

/// The fixture of each kind of envelope, by a match with no wildcard: a new kind fails to compile until it has a vector.
fn vector_of(envelope: &SignalEnvelope) -> &'static str {
    match envelope {
        SignalEnvelope::Offer { .. } => "signal-envelope-offer.json",
        SignalEnvelope::Answer { .. } => "signal-envelope-answer.json",
        SignalEnvelope::Error { .. } => "signal-envelope-error.json",
    }
}

#[test]
fn an_envelope_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in ENVELOPES {
        let fixture = line(text);
        let value = value();

        assert_eq!(
            vector_of(&value),
            *file,
            "{file}: the row is the one of its kind"
        );
        let written = serde_json::to_string(&value).expect("an envelope serializes");
        assert_eq!(
            written, fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );

        let read: SignalEnvelope =
            serde_json::from_str(fixture).expect("the fixture is an envelope");
        match (read, value) {
            (
                SignalEnvelope::Offer {
                    version,
                    endpoint_id,
                    sdp,
                },
                SignalEnvelope::Offer {
                    version: want_version,
                    endpoint_id: want_id,
                    sdp: want_sdp,
                },
            )
            | (
                SignalEnvelope::Answer {
                    version,
                    endpoint_id,
                    sdp,
                },
                SignalEnvelope::Answer {
                    version: want_version,
                    endpoint_id: want_id,
                    sdp: want_sdp,
                },
            ) => {
                assert_eq!(version, want_version, "{file}: v");
                assert_eq!(endpoint_id, want_id, "{file}: endpoint_id");
                assert_eq!(sdp, want_sdp, "{file}: sdp");
            }
            (
                SignalEnvelope::Error { version, reason },
                SignalEnvelope::Error {
                    version: want_version,
                    reason: want_reason,
                },
            ) => {
                assert_eq!(version, want_version, "{file}: v");
                assert_eq!(reason, want_reason, "{file}: reason");
            }
            (read, value) => panic!("{file}: read {read:?}, wanted {value:?}"),
        }
    }
}

/// The custom address of an endpoint: the data of a custom address, which is the endpoint id.
const ADDRESSES: &[Row<EndpointId>] = &[Row {
    file: "custom-addr-app-1.hex",
    text: include_str!("../wire-vectors/custom-addr-app-1.hex"),
    value: endpoint,
}];

#[test]
fn a_custom_address_is_the_endpoint_id_under_the_transport_id() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in ADDRESSES {
        let fixture = line(text);
        let value = value();

        let address = custom_addr(value);
        assert_eq!(
            hex_of(address.data()),
            fixture,
            "{file}: the bytes it is written as, to paste into the fixture"
        );
        assert_eq!(
            address.id(),
            WEBRTC_TRANSPORT_ID,
            "{file}: the transport id"
        );
        assert_eq!(
            parse_custom_addr(&address).expect("an address of this transport"),
            value,
            "{file}: it reads back"
        );
    }
}

/// The constants that the two ends of a session share.
const CONSTANTS: &[Row<String>] = &[Row {
    file: "constants.txt",
    text: include_str!("../wire-vectors/constants.txt"),
    value: || {
        format!(
            "DATA_CHANNEL_LABEL\t{DATA_CHANNEL_LABEL}\nWEBRTC_TRANSPORT_ID\t{WEBRTC_TRANSPORT_ID:#x}\nSIGNAL_VERSION\t{SIGNAL_VERSION}\nMAX_ENVELOPE_BYTES\t{MAX_ENVELOPE_BYTES}"
        )
    },
}];

#[test]
fn the_constants_of_the_session_are_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in CONSTANTS {
        assert_eq!(
            value(),
            line(text),
            "{file}: the text it is written as, to paste into the fixture"
        );
    }
}

/// The id of the transport is written in two crates, and nothing else ties them: the one that selects a path by it and the one that makes the address.
#[test]
fn the_two_copies_of_the_webrtc_transport_id_are_one_number() {
    let _guard = ::habilis_network_test_tracing::init();

    assert_eq!(
        WEBRTC_TRANSPORT_ID,
        habilis_network_iroh_transport_util::WEBRTC_TRANSPORT_ID,
        "the address of this crate and the rung of the util crate name one transport"
    );
}
