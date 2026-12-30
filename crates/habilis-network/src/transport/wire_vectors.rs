//! The wire vectors of the engine planes that live under `transport`: the fixtures are in `wire-vectors/` of the crate.

use std::net::SocketAddr;
use std::str;

use iroh::{EndpointAddr, RelayUrl, SecretKey};

use crate::beacon::BEACON_WHO_ALPN;
use crate::gossip;
use crate::protocol::{AuthorKey, MeshId};
use crate::row::{Row, bytes_of, check_text_rows, hex_of};
use crate::transport::payload_path::GOSSIP_RELAY_REFUSED_CODE;
use crate::transport::unicast_acceptor::{DROPPED, HELD, NOT_TAKEN, UNCOMMITTED};
use crate::transport::webrtc::{NUDGE_ALPN, close_code};
use crate::transport::{
    CHUNKS_ALPN, MESH_WEBRTC_SIGNAL_ALPN, UNICAST_ALPN, frame_length, proven_endpoints,
};

/// The ALPN names: the bytes that a dial and a router agree on to tell the protocols of the engine apart, one line per
/// protocol, the short name and the name, tab between. A change of one of them splits the mesh in two that cannot talk.
fn alpn_table() -> String {
    let alpns: [(&str, &[u8]); 5] = [
        ("unicast", UNICAST_ALPN),
        ("chunks", CHUNKS_ALPN),
        ("beacon-who", BEACON_WHO_ALPN),
        ("webrtc-signal", MESH_WEBRTC_SIGNAL_ALPN),
        ("nudge", NUDGE_ALPN),
    ];
    let lines: Vec<String> = alpns
        .iter()
        .map(|(name, alpn)| format!("{name}\t{}", str::from_utf8(alpn).expect("an ALPN is text")))
        .collect();
    lines.join("\n")
}

/// The byte that says "held", and the codes of the resets of a unicast stream.
fn unicast_codes() -> String {
    format!("held\t{HELD}\nnot-taken\t{NOT_TAKEN}\nuncommitted\t{UNCOMMITTED}\ndropped\t{DROPPED}")
}

/// The close codes of the transport plane, one line each, the name and the number, tab between. A peer that does not
/// know a code sees a closed connection and retries, but two meanings on one number would be a silent bug.
fn close_codes() -> String {
    let codes: [(&str, u32); 9] = [
        ("cap-refused", close_code::CAP_REFUSED),
        ("signal-failed", close_code::SIGNAL_FAILED),
        ("signal-aborted", close_code::SIGNAL_ABORTED),
        ("gossip-relay-refused", GOSSIP_RELAY_REFUSED_CODE),
        ("unicast-relay-refused", close_code::UNICAST_RELAY_REFUSED),
        ("idle", close_code::IDLE),
        ("not-a-neighbor", close_code::NOT_A_NEIGHBOR),
        ("evicted", close_code::EVICTED),
        ("signal-crossed", close_code::SIGNAL_CROSSED),
    ];
    let lines: Vec<String> = codes
        .iter()
        .map(|(name, code)| format!("{name}\t{code}"))
        .collect();
    lines.join("\n")
}

/// The proof that an endpoint gives for a signing key on a mesh (the peer info of a member names its endpoint, and this
/// proves it holds the endpoint key): the signature over the domain `habilis-network/peerinfo-endpoint-proof/1`, the mesh and
/// the key, from a fixed endpoint key.
/// Ed25519 is deterministic, so the text is fixed, and it pins the bytes that the proof signs.
fn endpoint_proof() -> String {
    let endpoint = SecretKey::from_bytes(&[3; 32]);
    proven_endpoints::sign(
        &endpoint,
        &MeshId::from("test"),
        &AuthorKey::from_bytes([4; 32]),
    )
}

/// The body of a `PeerInfo`: the address of the endpoint, its proof, the seal key, the number of the frame in its session,
/// and the flag of a node that holds the rendezvous.
fn peer_info_body() -> String {
    let endpoint = SecretKey::from_bytes(&[3; 32]).public();
    let relay: RelayUrl = "https://relay.example.com./".parse().expect("a relay url");
    let at = SocketAddr::from(([192, 0, 2, 1], 4001));
    let address: EndpointAddr = EndpointAddr::new(endpoint)
        .with_ip_addr(at)
        .with_relay_url(relay);
    let seal = x25519_dalek::PublicKey::from([7; 32]);
    gossip::peer_info_json(&address, endpoint_proof(), true, &seal, 2).to_string()
}

/// The tables of names and codes.
const TABLES: &[Row<String>] = &[
    Row {
        file: "alpn-table.txt",
        text: include_str!("../../wire-vectors/alpn-table.txt"),
        value: alpn_table,
    },
    Row {
        file: "webrtc-close-codes.txt",
        text: include_str!("../../wire-vectors/webrtc-close-codes.txt"),
        value: close_codes,
    },
    Row {
        file: "peerinfo-endpoint-proof-v1-signature.hex",
        text: include_str!("../../wire-vectors/peerinfo-endpoint-proof-v1-signature.hex"),
        value: endpoint_proof,
    },
    Row {
        file: "peerinfo-body.json",
        text: include_str!("../../wire-vectors/peerinfo-body.json"),
        value: peer_info_body,
    },
    Row {
        file: "unicast-codes.txt",
        text: include_str!("../../wire-vectors/unicast-codes.txt"),
        value: unicast_codes,
    },
];

/// The length that opens a unicast frame: four bytes, big endian. The value is above 2^24, so each byte tells its place.
const LENGTHS: &[Row<usize>] = &[Row {
    file: "unicast-length.hex",
    text: include_str!("../../wire-vectors/unicast-length.hex"),
    value: || 0x0102_0304,
}];

#[test]
fn the_tables_are_written_as_their_fixtures() {
    check_text_rows(TABLES);
}

#[test]
fn a_unicast_length_is_written_as_its_fixture_and_read_back_from_it() {
    for row in LENGTHS {
        let length = (row.value)();
        let written = frame_length::encode(length).expect("the length fits four bytes");

        assert_eq!(
            hex_of(&written),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
        let prefix: [u8; 4] = bytes_of(row.fixture())
            .try_into()
            .expect("a length is four bytes");
        assert_eq!(frame_length::decode(prefix), length, "{}: length", row.file);
    }
}

/// The proof of the fixture verifies for the endpoint, the mesh and the key that made it, and for no other mesh.
#[test]
fn the_endpoint_proof_of_the_fixture_verifies_for_its_mesh_alone() {
    let endpoint = SecretKey::from_bytes(&[3; 32]).public();
    let signer = AuthorKey::from_bytes([4; 32]);
    let proof =
        include_str!("../../wire-vectors/peerinfo-endpoint-proof-v1-signature.hex").trim_end();

    assert!(
        proven_endpoints::verifies(endpoint, &MeshId::from("test"), &signer, proof),
        "the proof verifies for its mesh"
    );
    assert!(
        !proven_endpoints::verifies(endpoint, &MeshId::from("other"), &signer, proof),
        "and not for another"
    );
}
