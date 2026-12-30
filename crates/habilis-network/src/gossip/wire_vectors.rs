//! The body of a `PeerInfo` of a member and of an observer, pinned by fixture files in `wire-vectors/`.
//!
//! The role is one key that only an observer has, so the body of a normal member is the same bytes as before the role. A
//! reader finds each value of the body by its key and passes over the keys that it does not know, so it reads the body
//! of an observer as it reads any other.

use std::str::FromStr as _;

use iroh::{EndpointAddr, SecretKey};
use serde_json::Value;

use super::merge_ctx::{peer_info_is_observer, peer_info_json, peer_info_seal_key};
use crate::member_role::MemberRole;
use crate::protocol::{MeshId, Message, MessageBody, Nickname, identity, peer_addr_error};

const MEMBER: &str = include_str!("../../wire-vectors/peer-info-body-member.json");
const OBSERVER: &str = include_str!("../../wire-vectors/peer-info-body-observer.json");

/// The address of every row: the public key of a fixed secret, and one IP address.
fn address() -> EndpointAddr {
    let id = SecretKey::from_bytes(&[1; 32]).public();
    EndpointAddr::new(id)
        .with_ip_addr(std::net::SocketAddr::from_str("192.0.2.1:4433").expect("a socket address"))
}

fn seal() -> x25519_dalek::PublicKey {
    x25519_dalek::PublicKey::from([7u8; 32])
}

fn text_of(file: &'static str) -> &'static str {
    file.strip_suffix('\n')
        .expect("a fixture ends with one newline")
}

#[test]
fn each_role_encodes_to_its_fixture_and_every_reader_takes_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for (text, role) in [
        (MEMBER, MemberRole::Member),
        (OBSERVER, MemberRole::Observer),
    ] {
        let body = peer_info_json(&address(), "proof".to_owned(), false, &seal(), role);
        assert_eq!(
            body.to_string(),
            text_of(text),
            "{role:?}: another text than the fixture"
        );

        // What every reader takes from a body, with no knowledge of the role.
        let parsed: Value = serde_json::from_str(text_of(text)).expect("the fixture parses");
        let (id, _) = peer_addr_error::endpoint_addr_from_json(&parsed).expect("an address");
        assert_eq!(id, address().id, "{role:?}: the endpoint");
        assert_eq!(peer_info_seal_key(&parsed), Some(seal()), "{role:?}: seal");

        assert_eq!(
            peer_info_is_observer(&parsed),
            role.is_observer(),
            "{role:?}: the role reads back"
        );

        // The whole frame verifies for a reader, whatever the body says.
        let mesh = MeshId::from("test");
        let nickname = Nickname::try_new("watch").expect("a nickname");
        let frame = Message::new_peer_info(
            &mesh,
            &nickname,
            MessageBody::try_new(text_of(text)).expect("a body"),
        )
        .sign(&identity::Identity::generate());
        let bytes = frame.serialize().expect("a frame serializes");
        let read = Message::parse(bytes.as_bytes()).expect("a frame parses");
        assert!(read.verify().is_ok(), "{role:?}: the signature holds");
    }
}
