use super::{
    AppFrameParams, AppTag, AppTagError, BuildMsgParams, CorrIdError, MeshId, Message, MessageBody,
    MessageId, MessageKind, Nickname, PresenceSubtype, build_msg_bytes,
};
use crate::AuthorKey;
use crate::messages::{MessageError, sole_addressee, wire_vectors};

use crate::identity;
use habilis_network_util::js_number::JsUint;
fn nick(name: &str) -> Nickname {
    Nickname::from(name)
}

/// A key that tells apart from the others by its seed byte.
fn key_of_seed(seed: u8) -> AuthorKey {
    AuthorKey::from_bytes([seed; 32])
}

fn sid() -> MeshId {
    MeshId::from("test")
}

#[test]
fn test_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let message = Message::new_app(
        &sid(),
        &nick("word-word"),
        AppFrameParams {
            tag: AppTag::try_new("app_msg").expect("a valid app tag"),
            to: None,
            corr: None,
            body: MessageBody::from("Hello, world!"),
        },
    );
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.id, message.id,
        "the parsed id matches the id of the message"
    );
    assert_eq!(
        parsed.kind,
        MessageKind::app_broadcast("app_msg"),
        "the parsed kind is an app broadcast with its tag"
    );
    assert_eq!(
        parsed.body, message.body,
        "the parsed body matches the body of the message"
    );
}

#[test]
fn app_tag_constructor_rejects_an_invalid_value() {
    let _guard = ::habilis_network_test_tracing::init();
    assert_eq!(
        AppTag::try_new("not-valid!"),
        Err(AppTagError::Invalid),
        "a tag with a dash is refused"
    );
}

#[test]
fn correlation_id_constructor_rejects_an_invalid_value() {
    let _guard = ::habilis_network_test_tracing::init();
    assert_eq!(
        super::CorrId::try_new(""),
        Err(CorrIdError::Invalid),
        "an empty id is refused"
    );
}

#[test]
fn test_alive_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let message = Message::new_alive(&sid(), &nick("word-word"));
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.kind,
        MessageKind::Presence {
            subtype: PresenceSubtype::Alive
        },
        "the parsed alive presence keeps its subtype"
    );
    assert_eq!(
        parsed.body.as_str(),
        "",
        "an alive presence has an empty body"
    );
}

#[test]
fn test_ping_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let message = Message::new_ping(&sid(), &nick("word-word"));
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    assert!(
        String::from_utf8_lossy(&bytes).contains("\"type\":\"ping\""),
        "a ping is written with the ping type"
    );
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(parsed.kind, MessageKind::Ping, "the parsed kind is a ping");
    assert_eq!(parsed.body.as_str(), "", "a ping has an empty body");
}

/// A browser builds and signs a link-state advertisement as a native node does: the builder
/// needs no operating system, so it must exist with the `host` feature off.
#[test]
fn a_link_state_message_is_built_signed_and_round_tripped_on_every_target() {
    let _guard = ::habilis_network_test_tracing::init();
    let identity = identity::Identity::generate();
    let message = Message::new_link_state(&sid(), &nick("word-word"), MessageBody::from("{}"))
        .sign(&identity);
    assert!(
        message.verify_signature(),
        "a link state message verifies its signature"
    );
    let parsed: Message = Message::parse(
        message
            .serialize()
            .expect("the fixture message is well formed, so it serializes")
            .as_bytes(),
    )
    .expect("the bytes just serialized from the fixture message parse back");
    assert_eq!(
        parsed.kind,
        MessageKind::LinkState,
        "the parsed kind is a link state message"
    );
    assert_eq!(
        parsed.body.as_str(),
        "{}",
        "a link state message has an empty object body"
    );
}

#[test]
fn test_pong_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let target = key_of_seed(3);
    let probe = MessageId::random();
    let message = Message::new_pong(&sid(), &nick("word-word"), target, &probe);
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.kind,
        MessageKind::Pong { to: target, probe },
        "the parsed kind is a pong to the probe's target"
    );
    assert_eq!(parsed.body.as_str(), "", "a pong has an empty body");
}

#[test]
fn a_joined_frame_carries_the_proof_in_its_body() {
    let _guard = ::habilis_network_test_tracing::init();
    let member = identity::Identity::generate();
    let session = identity::Identity::generate();
    let author = nick("word-word");
    let proof: identity::IdentityProof = member.prove(
        &session.author_key(),
        author.as_ref(),
        sid().as_ref(),
        JsUint::from(3),
    );
    let message = Message::new_joined_with_proof(&sid(), &author, &proof);
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    let held = parsed.joined_proof().expect("the body holds a proof");
    assert!(
        identity::verify_proof(
            &held,
            &session.author_key(),
            author.as_ref(),
            sid().as_ref()
        ),
        "the proof in the body verifies"
    );
    assert!(
        Message::new_joined(&sid(), &author)
            .joined_proof()
            .is_none(),
        "an empty body holds no proof"
    );
}

#[test]
fn test_proof_request_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let target = key_of_seed(9);
    let message = Message::new_proof_request(&sid(), &nick("word-word"), target);
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.kind,
        MessageKind::ProofRequest { to: target },
        "the parsed kind is a proof request to the target"
    );
    assert!(
        String::from_utf8_lossy(&bytes).contains(&format!(r#""to":"{target}""#)),
        "the recipient is on the wire as 64 hex digits of the key, like the recipient of a pong"
    );
    assert_eq!(
        sole_addressee(&parsed.kind),
        Some(&target),
        "the router addresses the request by the key"
    );
    assert_eq!(
        parsed.body.as_str(),
        "",
        "a proof request has an empty body"
    );
}

#[test]
fn test_task_status_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let target = key_of_seed(1);
    let message = Message::new_app(
        &sid(),
        &nick("word-word"),
        AppFrameParams {
            tag: AppTag::try_new("app_status").expect("a valid app tag"),
            to: Some(target),
            corr: None,
            body: MessageBody::from(r#"{"kind":"status-update"}"#),
        },
    );
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let wire = String::from_utf8_lossy(&bytes);
    assert!(
        wire.contains("\"type\":\"app\""),
        "a task status is written with the app type"
    );
    assert!(
        wire.contains("\"tag\":\"app_status\""),
        "a task status is written with its app status tag"
    );
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.kind,
        MessageKind::app_to("app_status", target, None),
        "the parsed kind is an app status to the target"
    );
    assert_eq!(
        parsed.body, message.body,
        "the parsed body matches the body of the task status"
    );
}

#[test]
fn test_task_artifact_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let target = key_of_seed(1);
    let message = Message::new_frame(
        &sid(),
        &nick("word-word"),
        MessageKind::app_to("app_artifact", target, None),
        MessageBody::from(r#"{"kind":"artifact-update"}"#),
    );
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    assert!(
        String::from_utf8_lossy(&bytes).contains("\"tag\":\"app_artifact\""),
        "a task artifact is written with its app artifact tag"
    );
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.kind,
        MessageKind::app_to("app_artifact", target, None),
        "the parsed kind is an app artifact to the target"
    );
}

#[test]
fn test_ext_round_trip() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut message = Message::new_app(
        &sid(),
        &nick("word-word"),
        AppFrameParams {
            tag: AppTag::try_new("app_msg").expect("a valid app tag"),
            to: None,
            corr: None,
            body: MessageBody::from("With ext."),
        },
    );
    message.ext = serde_json::json!({"tags": ["rust", "p2p"], "priority": 1});
    let bytes = message
        .serialize()
        .expect("the fixture message is well formed, so it serializes");
    let parsed = Message::parse(&bytes).expect("the bytes just serialized are a valid message");
    assert_eq!(
        parsed.ext["tags"][0], "rust",
        "the first extension tag survives a round trip"
    );
    assert_eq!(
        parsed.ext["priority"], 1,
        "the extension priority survives a round trip"
    );
}

/// A valid UUID for the hand-written wire-JSON fixtures below (the
/// validating `MessageId` deserialize rejects non-UUID ids).
const FIXTURE_ID: &str = "550e8400-e29b-41d4-a716-446655440000";
const FIXTURE_MESH: &str = "AgcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBHRlc3QCAAcH5oemSQ";

#[test]
fn test_unknown_ext_fields_ignored() {
    let _guard = ::habilis_network_test_tracing::init();
    let json = format!(
        r#"{{"v":"19.0","id":"{FIXTURE_ID}","type":"app","tag":"app_msg","mesh":"{FIXTURE_MESH}","author":"a-b","ts":0,"body":"hi","ext":{{"future_field":"value","another":42}}}}"#
    );
    let parsed =
        Message::parse(json.as_bytes()).expect("the JSON literal in this test is a valid message");
    assert_eq!(
        parsed.body.as_str(),
        "hi",
        "the body is read past unknown extension fields"
    );
    assert_eq!(
        parsed.ext["future_field"], "value",
        "an unknown extension field is kept in the extension"
    );
}

#[test]
fn test_missing_ext_defaults_to_empty_object() {
    let _guard = ::habilis_network_test_tracing::init();
    let json = format!(
        r#"{{"v":"19.0","id":"{FIXTURE_ID}","type":"app","tag":"app_msg","mesh":"{FIXTURE_MESH}","author":"a-b","ts":0,"body":"hi"}}"#
    );
    let parsed =
        Message::parse(json.as_bytes()).expect("the JSON literal in this test is a valid message");
    assert_eq!(
        parsed.ext,
        serde_json::json!({}),
        "a missing extension defaults to an empty object"
    );
}

#[test]
fn test_version_mismatch_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    // A message of another version is refused, so the state of two versions
    // never folds silently.
    let json = format!(
        r#"{{"v":"1.0","id":"{FIXTURE_ID}","type":"msg","mesh":"test","author":"a-b","ts":0,"body":"hi","ext":{{}}}}"#
    );
    assert!(
        Message::parse(json.as_bytes()).is_err(),
        "a message with another version is refused"
    );
}

// Crafted wire messages that a correct client never produces: the
// validating newtype `Deserialize` impls must reject them at `parse`, so a
// malicious peer cannot crash the daemon (bad id) or inject terminal
// escapes / spoof the `<nick>`/`#mesh` conventions (bad body/author).
#[test]
fn parse_rejects_non_uuid_id() {
    let _guard = ::habilis_network_test_tracing::init();
    let json = r#"{"v":"19.0","id":"not-a-uuid","type":"app","tag":"app_msg","mesh":"test","author":"a-b","ts":0,"body":"hi","ext":{}}"#;
    assert!(
        Message::parse(json.as_bytes()).is_err(),
        "a message with a non-uuid id is refused"
    );
}

#[test]
fn parse_rejects_control_char_body() {
    let _guard = ::habilis_network_test_tracing::init();
    let json = format!(
        r#"{{"v":"19.0","id":"{FIXTURE_ID}","type":"app","tag":"app_msg","mesh":"test","author":"a-b","ts":0,"body":"evil\u0000body","ext":{{}}}}"#
    );
    assert!(
        Message::parse(json.as_bytes()).is_err(),
        "a message with a control character in its body is refused"
    );
}

#[test]
fn parse_rejects_unsafe_author_nickname() {
    let _guard = ::habilis_network_test_tracing::init();
    let json = format!(
        r#"{{"v":"19.0","id":"{FIXTURE_ID}","type":"app","tag":"app_msg","mesh":"test","author":"a#b","ts":0,"body":"hi","ext":{{}}}}"#
    );
    assert!(
        Message::parse(json.as_bytes()).is_err(),
        "a message with an unsafe author nickname is refused"
    );
}

#[test]
fn parse_rejects_malformed_integrity_fields() {
    let _guard = ::habilis_network_test_tracing::init();
    // Each integrity field (pubkey / sig) must be rejected at `parse` when present but not
    // well-formed lowercase hex, so a crafted value never reaches signature verification.
    let base = |extra: &str| {
        format!(
            r#"{{"v":"19.0","id":"{FIXTURE_ID}","type":"app","tag":"app_msg","mesh":"{FIXTURE_MESH}","author":"a-b","ts":0,"body":"hi"{extra},"ext":{{}}}}"#
        )
    };
    // Each malformed field comes with a well-formed partner, so that the pairing rule (a key
    // without a signature) cannot be the reason for the reject, and the error names the field.
    let good_sig = format!(r#","sig":"{}""#, "cd".repeat(64));
    let good_key = format!(r#","pubkey":"{}""#, "ab".repeat(32));
    for (extra, reason) in [
        // 3KB garbage pubkey, and an uppercase one that is also too short.
        (
            format!(r#","pubkey":"{}"{good_sig}"#, "z".repeat(3000)),
            "malformed pubkey",
        ),
        (format!(r#","pubkey":"AABB"{good_sig}"#), "malformed pubkey"),
        (
            format!(r#"{good_key},"sig":"nothex""#),
            "malformed signature",
        ),
        (
            format!(r#"{good_key},"sig":"{}""#, "CD".repeat(64)),
            "malformed signature",
        ),
        // Too short.
    ] {
        let error =
            Message::parse(base(&extra).as_bytes()).expect_err(&format!("should reject: {extra}"));
        assert_eq!(error.to_string(), reason, "for: {extra}");
    }
    // A well-formed (if unverifiable) 64-hex pubkey with a 128-hex signature still parses —
    // shape only; the signature gate is a separate, later check.
    let ok = base(&format!(
        r#","pubkey":"{}","sig":"{}""#,
        "ab".repeat(32),
        "cd".repeat(64)
    ));
    assert!(
        Message::parse(ok.as_bytes()).is_ok(),
        "a message with well formed integrity fields parses"
    );
    // A pubkey alone does not parse: a message holds a key and its signature, or neither.
    let key_only = base(&format!(r#","pubkey":"{}""#, "ab".repeat(32)));
    assert!(
        Message::parse(key_only.as_bytes()).is_err(),
        "a message with only a key field is refused"
    );
}

#[test]
fn build_msg_bytes_message() {
    let _guard = ::habilis_network_test_tracing::init();
    let alice = nick("alice");
    let identity = identity::Identity::generate();
    let (bytes, built) = build_msg_bytes(
        BuildMsgParams {
            tag: AppTag::try_new("app_msg").expect("a valid app tag"),
            mesh: &sid(),
            author: &alice,
            body: MessageBody::from("hello"),
        },
        &identity,
    )
    .expect("the build params in this test are valid, so the build succeeds");
    assert!(!built.id.as_str().is_empty(), "the built message has an id");
    assert!(!bytes.is_empty(), "the built message has bytes");
    let message = Message::parse(bytes.as_bytes())
        .expect("the bytes were built from a valid message just above");
    assert_eq!(
        message.body.as_str(),
        "hello",
        "the built message keeps its body"
    );
    assert_eq!(message.author, alice, "the built message names its author");
}

mod signing {
    use super::super::{CorrId, Message, MessageKind};
    use crate::identity::Identity;

    fn identity() -> Identity {
        Identity::generate()
    }

    #[test]
    fn signed_message_verifies() {
        let _guard = ::habilis_network_test_tracing::init();
        let message =
            Message::fixture(MessageKind::app_broadcast("app_msg"), "hello").sign(&identity());
        assert!(
            message.signer.is_some(),
            "a signed message carries a signer"
        );
        assert!(
            message.verify_signature(),
            "a signed message verifies its signature"
        );
    }

    #[test]
    fn unsigned_message_does_not_verify() {
        let _guard = ::habilis_network_test_tracing::init();
        let message = Message::fixture(MessageKind::app_broadcast("app_msg"), "hello");
        assert!(
            !message.verify_signature(),
            "empty pubkey/sig must not verify"
        );
    }

    #[test]
    fn tampered_body_breaks_signature() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut message = Message::fixture(MessageKind::app_broadcast("app_msg"), "hello")
            .sign(&identity())
            .into_message();
        message.body = "tampered".into();
        assert!(
            !message.verify_signature(),
            "a tampered body breaks the signature"
        );
    }

    #[test]
    fn tampered_author_breaks_signature() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut message = Message::fixture(MessageKind::app_broadcast("app_msg"), "hello")
            .sign(&identity())
            .into_message();
        message.author = "impostor-bot".into();
        assert!(
            !message.verify_signature(),
            "a tampered author breaks the signature"
        );
    }

    #[test]
    fn tampered_task_target_breaks_signature() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut message = Message::fixture(
            MessageKind::app_to("app_status", super::key_of_seed(1), None),
            "{}",
        )
        .sign(&identity())
        .into_message();
        assert!(
            message.verify_signature(),
            "a tampered task target keeps the signature valid"
        );
        message.kind = MessageKind::app_to("app_status", super::key_of_seed(2), None);
        assert!(
            !message.verify_signature(),
            "directed `to` is a signed field"
        );
    }

    #[test]
    fn tampered_corr_breaks_signature() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut message: Message = Message::fixture(
            MessageKind::app_to(
                "app_req",
                super::key_of_seed(1),
                Some(CorrId::try_new("aaaa").expect("a valid correlation id")),
            ),
            "{}",
        )
        .sign(&identity())
        .into_message();
        message.kind = MessageKind::app_to(
            "app_req",
            super::key_of_seed(1),
            Some(CorrId::try_new("bbbb").expect("a valid correlation id")),
        );
        assert!(!message.verify_signature(), "`corr` is a signed field");
    }

    #[test]
    fn signature_survives_wire_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let message =
            Message::fixture(MessageKind::app_broadcast("app_msg"), "hi").sign(&identity());
        let parsed: Message = Message::parse(
            message
                .serialize()
                .expect("the fixture message is well formed, so it serializes")
                .as_bytes(),
        )
        .expect("the bytes just serialized from the fixture message parse back");
        assert!(
            parsed.verify_signature(),
            "the signature survives a wire round trip"
        );
        assert_eq!(
            parsed.signer, message.signer,
            "the signer survives a wire round trip"
        );
    }

    #[test]
    fn unsigned_wire_omits_signature_fields() {
        let _guard = ::habilis_network_test_tracing::init();
        // The skip-if-empty fields keep the signature fields out of an
        // unsigned message.
        let bytes = Message::fixture(MessageKind::app_broadcast("app_msg"), "hi")
            .serialize()
            .expect("the fixture arguments are valid, so the fixture message builds");
        let wire = String::from_utf8(bytes).expect("a serialized message is UTF-8 JSON");
        assert!(!wire.contains("pubkey"), "{wire}");
        assert!(!wire.contains("\"sig\""), "{wire}");
    }
}

mod prop {
    use arbitrary::{Result, Unstructured};
    use habilis_network_property::{Paths, Property, bytes, mutated, text};

    use super::super::{
        AppFrameParams, AppTag, MAX_MESSAGE_SIZE, Message, MessageBody, MessageError, MessageId,
        MessageKind, Nickname, VERSION,
    };
    use crate::generate::{message_body, nickname};
    use crate::identity::Identity;
    use habilis_network_util::unix_secs::UnixSecs;

    /// The controls that a body refuses: each C0 one but tab, newline and carriage return, then DEL
    /// and each C1 one.
    const CONTROLS: &str = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x0b\x0c\x0e\x0f\
        \x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f\x7f\
        \u{80}\u{81}\u{82}\u{83}\u{84}\u{85}\u{86}\u{87}\u{88}\u{89}\u{8a}\u{8b}\u{8c}\u{8d}\u{8e}\u{8f}\
        \u{90}\u{91}\u{92}\u{93}\u{94}\u{95}\u{96}\u{97}\u{98}\u{99}\u{9a}\u{9b}\u{9c}\u{9d}\u{9e}\u{9f}";

    fn app_message(author: &Nickname, body: MessageBody) -> Message {
        let tag = AppTag::try_new("app_msg").expect("a valid app tag");
        let params = AppFrameParams {
            tag,
            to: None,
            corr: None,
            body,
        };
        Message::new_app(&super::sid(), author, params)
    }

    fn sent_and_parsed(message: &Message) -> Message {
        let bytes = message
            .serialize()
            .expect("the fixture message is well formed, so it serializes");
        Message::parse(&bytes).expect("the bytes just serialized are a valid message")
    }

    /// The constructor takes the id and the time of a message from the system. Both come from the
    /// input here, so that `PROPERTY_REPLAY` gives the same frame.
    fn pinned(input: &mut Unstructured<'_>, mut message: Message) -> Result<Message> {
        let sequence: u32 = input.arbitrary()?;
        let id = format!("00000000-0000-4000-8000-{sequence:012x}");
        message.id = MessageId::from(id.as_str());
        message.timestamp = UnixSecs::from(i64::from(sequence));
        Ok(message)
    }

    fn round_trip(input: &mut Unstructured<'_>, max_chars: usize) -> Result<()> {
        let author = nickname(input)?;
        let message = app_message(&author, message_body(input, max_chars)?);
        let message = pinned(input, message)?;
        let parsed = sent_and_parsed(&message);
        assert_eq!(parsed.body, message.body, "the body after the parse");
        assert_eq!(parsed.author, message.author, "the author after the parse");
        assert_eq!(parsed.version, VERSION, "the version after the parse");
        assert_eq!(
            parsed.kind,
            MessageKind::app_broadcast("app_msg"),
            "the kind after the parse"
        );
        Ok(())
    }

    #[test]
    fn prop_message_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(1024).check(|input| round_trip(input, 200));
    }

    /// Every printable ASCII character, so that a quote and a backslash, which JSON escapes, are
    /// in most bodies.
    #[test]
    fn prop_ascii_body_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let printable: String = (' '..='~').collect();
        Property::new(512).check(|input| {
            let body = text(input, 0..=200, &printable)?;
            let body = MessageBody::try_new(&body).expect("printable ASCII is a body");
            let author = nickname(input)?;
            let message = pinned(input, app_message(&author, body))?;
            assert_eq!(
                sent_and_parsed(&message).body,
                message.body,
                "the body after the parse"
            );
            Ok(())
        });
    }

    /// A frame that parses is a message that the writer gives back as it is. Only a frame near the
    /// size cap can grow past it when it is written again.
    fn assert_stable(data: &[u8]) -> bool {
        let Ok(parsed) = Message::parse(data) else {
            return false;
        };
        let written = match parsed.serialize() {
            Ok(written) => written,
            Err(other) => panic!("a parsed message does not serialize: {other}"),
        };
        let again = Message::parse(&written).expect("what the writer wrote parses");
        assert_eq!(
            again.canonical_bytes(),
            parsed.canonical_bytes(),
            "the signed fields after a second trip"
        );
        assert_eq!(
            again.serialize().expect("it serialized before"),
            written,
            "one spelling"
        );
        true
    }

    #[test]
    fn prop_a_parse_of_a_frame_is_stable() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut paths = Paths::default();
        Property::new(512).check(|input| {
            let author = nickname(input)?;
            let seed: [u8; 32] = input.arbitrary()?;
            let message = app_message(&author, message_body(input, 20)?);
            let message = pinned(input, message)?.sign(&Identity::from_seed(&seed));
            let frame = message.serialize().expect("a small message serializes");
            let valid = frame.as_bytes().to_vec();
            let parsed = Message::parse(&valid).expect("a written frame parses");
            assert_eq!(
                parsed.serialize().expect("it serialized before"),
                valid,
                "the frame that was written"
            );
            paths.record(assert_stable(&mutated(input, &valid)?));
            // Another value in 1 field of the JSON keeps the form of the frame.
            let mut json: serde_json::Value =
                serde_json::from_slice(&valid).expect("a frame is JSON");
            let object = json.as_object().expect("a frame is an object");
            let fields: Vec<String> = object.keys().cloned().collect();
            let field = input.choose(&fields)?.clone();
            json[field] = match input.int_in_range(0..=2_u8)? {
                0 => serde_json::Value::from(text(input, 0..=40, "abc019 -_")?),
                1 => {
                    let number: u32 = input.arbitrary()?;
                    serde_json::Value::from(number)
                }
                _ => serde_json::Value::Null,
            };
            let other = serde_json::to_vec(&json).expect("a value serializes");
            paths.record(assert_stable(&other));
            paths.record(assert_stable(&bytes(input, 0..=200)?));

            Ok(())
        });
        paths.assert_both("Message::parse");
    }

    #[test]
    fn prop_presence_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(16).check(|input| {
            let author = Nickname::from("test-nick");
            let message = if input.arbitrary()? {
                Message::new_joined(&super::sid(), &author)
            } else {
                Message::new_left(&super::sid(), &author)
            };
            let message = pinned(input, message)?;
            assert_eq!(
                sent_and_parsed(&message).kind,
                message.kind,
                "the presence after the parse"
            );
            Ok(())
        });
    }

    #[test]
    fn prop_control_chars_rejected() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(64).check(|input| {
            let body = text(input, 1..=10, CONTROLS)?;
            assert!(MessageBody::try_new(&body).is_err(), "{body:?}");
            Ok(())
        });
    }

    #[test]
    fn prop_unicode_body_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(512).check(|input| round_trip(input, 50));
    }

    /// A body as large as the frame limit, so that both sides of the limit occur.
    #[test]
    fn prop_serialized_size_within_limit() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(16 * 1024).check(|input| {
            let body = message_body(input, MAX_MESSAGE_SIZE)?;
            let message = app_message(&Nickname::from("nick-name"), body);
            match pinned(input, message)?.serialize() {
                Ok(bytes) => assert!(bytes.len() <= MAX_MESSAGE_SIZE, "{}", bytes.len()),
                Err(MessageError::Oversize { bytes }) => {
                    assert!(bytes > MAX_MESSAGE_SIZE, "refused at {bytes} bytes");
                }
                Err(error) => panic!("a body does not fail for {error}"),
            }
            Ok(())
        });
    }
}

/// The wire form of a signed message, captured from the code at the base commit with a fixed key
/// (`SecretKey::from_bytes(&[7; 32])`). A change that moves one byte of it is a wire change.
// The verified.rs doctests repeat this literal, so a change to it touches both files.
const SIGNED_WIRE: &str = wire_vectors::without_newline(include_str!(
    "../../wire-vectors/message-v19-signed-app.json"
));

/// The same message with no `pubkey` and no `sig` key: the canonical pre-signing form.
const UNSIGNED_WIRE: &str = wire_vectors::without_newline(include_str!(
    "../../wire-vectors/message-v19-unsigned-app.json"
));

/// [`UNSIGNED_WIRE`] with both keys present and empty.
const EMPTY_KEYS_WIRE: &str = r#"{"v":"19.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"","sig":"","ext":{}}"#;

/// [`SIGNED_WIRE`] with the `sig` key removed: a key and no signature.
const KEY_ONLY_WIRE: &str = r#"{"v":"19.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","ext":{}}"#;

const SIGNED_PUBKEY: &str = "ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
fn hex(bytes: &[u8]) -> String {
    identity::encode_hex(bytes)
}

#[test]
fn a_message_of_another_version_is_refused_and_the_error_names_both_versions() {
    let _guard = ::habilis_network_test_tracing::init();
    let other = SIGNED_WIRE.replacen(r#""v":"19.0""#, r#""v":"18.0""#, 1);
    let Err(error) = Message::parse(other.as_bytes()) else {
        panic!("a 19.0 build parsed a message of version 18.0");
    };
    assert!(
        matches!(&error, MessageError::UnsupportedVersion(version) if version == "18.0"),
        "the refusal is an unsupported version: {error}"
    );
    assert_eq!(
        error.to_string(),
        "unsupported protocol version: 18.0 (this build reads 19.0)",
        "the error names the wire version and the version of this build"
    );
}

/// A version can change the text of a mesh id, and then the frame fails on the id before its version is
/// compared. The version is still the cause to name.
#[test]
fn a_frame_of_another_version_with_a_mesh_id_that_does_not_read_is_refused_by_its_version() {
    let _guard = ::habilis_network_test_tracing::init();
    let other = SIGNED_WIRE
        .replacen(r#""v":"19.0""#, r#""v":"18.0""#, 1)
        .replacen(r#""mesh":""#, r#""mesh":"+"#, 1);
    assert!(
        other.contains(r#""mesh":"+"#),
        "the mesh id of the frame changed"
    );

    let refused = Message::parse(other.as_bytes()).expect_err("a frame of 18.0 parses");

    assert!(
        matches!(&refused, MessageError::UnsupportedVersion(version) if version == "18.0"),
        "the frame was not refused by its version: {refused:?}"
    );
}

/// Golden: the bytes of a signed message are fixed. The JSON text, the signed bytes, the content
/// hash, and the dedup key each equal a literal captured at the base commit.
#[test]
fn a_signed_message_keeps_its_wire_form() {
    let _guard = ::habilis_network_test_tracing::init();
    let parsed = Message::parse(SIGNED_WIRE.as_bytes()).expect("the signed literal parses");
    assert!(
        parsed.verify_signature(),
        "the literal carries a valid signature"
    );
    assert_eq!(
        parsed
            .author_key()
            .expect("the parsed message is signed, so it carries an author key")
            .to_string(),
        SIGNED_PUBKEY,
        "the parsed author key matches the signed key"
    );
    assert_eq!(
        serde_json::to_string(&super::Wire(&parsed))
            .expect("the parsed signed message has a wire form that serializes"),
        SIGNED_WIRE,
        "the signed message keeps its wire form"
    );
    assert_eq!(
        hex(parsed.dedup_key().as_bytes()),
        "c7ba26a2ed0d21f0e8913dd8b4456086",
        "the dedup key keeps its hex form"
    );
}

/// Golden: a message with no `pubkey` key and no `sig` key parses, reads as unsigned, and does
/// not verify. Its JSON stays free of the two keys.
#[test]
fn a_message_with_no_key_fields_parses_as_unsigned() {
    let _guard = ::habilis_network_test_tracing::init();
    let parsed = Message::parse(UNSIGNED_WIRE.as_bytes()).expect("the unsigned literal parses");
    assert!(
        parsed.signer.is_none(),
        "a message with no key fields parses as unsigned"
    );
    assert!(
        !parsed.verify_signature(),
        "an unsigned message does not verify"
    );
    assert_eq!(
        serde_json::to_string(&super::Wire(&parsed))
            .expect("the parsed signed message has a wire form that serializes"),
        UNSIGNED_WIRE,
        "the unsigned message keeps its wire form"
    );
}

/// Golden: `"pubkey": ""` and `"sig": ""` parse as the unsigned form. The keys do not come back on
/// serialize, and the signed bytes equal those of a message with no key fields.
#[test]
fn empty_key_fields_parse_as_unsigned_and_serialize_without_the_keys() {
    let _guard = ::habilis_network_test_tracing::init();
    let parsed = Message::parse(EMPTY_KEYS_WIRE.as_bytes()).expect("empty key fields parse");
    assert!(
        parsed.signer.is_none(),
        "empty key fields parse as unsigned"
    );
    assert!(
        !parsed.verify_signature(),
        "a message with empty key fields does not verify"
    );
    assert_eq!(
        serde_json::to_string(&super::Wire(&parsed))
            .expect("the parsed signed message has a wire form that serializes"),
        UNSIGNED_WIRE,
        "empty key fields are left out of the wire form"
    );
    assert_eq!(
        parsed.canonical_bytes(),
        Message::parse(UNSIGNED_WIRE.as_bytes())
            .expect("the unsigned literal parses")
            .canonical_bytes(),
        "empty key fields keep the unsigned canonical form"
    );
}

/// A key with no signature is a parse error, and so is a signature with no key: a message holds
/// both or neither. This is a decision of wave 2 (the parser only: no sender emits either, so
/// no emitted byte moves). Before it, the key-only literal parsed, kept the key, and did not
/// verify.
#[test]
fn a_key_with_no_signature_is_rejected_and_so_is_a_signature_with_no_key() {
    let _guard = ::habilis_network_test_tracing::init();
    let no_sig = Message::parse(KEY_ONLY_WIRE.as_bytes()).expect_err("a key with no signature");
    assert_eq!(
        no_sig.to_string(),
        "pubkey without a signature",
        "a key with no signature is named in the error"
    );

    let sig_only = SIGNED_WIRE.replace(&format!(r#""pubkey":"{SIGNED_PUBKEY}","#), "");
    assert!(
        !sig_only.contains("pubkey"),
        "a signature with no key does not show a key"
    );
    let no_key = Message::parse(sig_only.as_bytes()).expect_err("a signature with no key");
    assert_eq!(
        no_key.to_string(),
        "signature without a pubkey",
        "a signature with no key is named in the error"
    );
}

mod verified {
    use super::super::{Message, MessageKind, Verified};
    use super::SIGNED_WIRE;
    use crate::identity::Identity;

    fn message(body: &str) -> Message {
        Message::fixture(MessageKind::app_broadcast("app_msg"), body)
    }

    #[test]
    fn a_signed_message_verifies_and_keeps_its_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::generate();
        let key = identity.author_key();
        let verified = message("hello").sign(&identity);
        assert_eq!(verified.key(), key, "a verified message keeps its key");
        let back = verified
            .into_message()
            .verify()
            .expect("a signed message verifies");
        assert_eq!(
            back.author_key(),
            Some(key),
            "the parsed message keeps its author key"
        );
    }

    #[test]
    fn an_unsigned_message_is_given_back_by_verify() {
        let _guard = ::habilis_network_test_tracing::init();
        let unsigned = message("hello");
        let back = unsigned
            .clone()
            .verify()
            .expect_err("an unsigned message does not verify");
        assert_eq!(
            back.body.as_str(),
            unsigned.body.as_str(),
            "an unsigned message is given back by verify with its body"
        );
        assert!(
            back.signer.is_none(),
            "an unsigned message is given back with no signer"
        );
    }

    #[test]
    fn a_tampered_body_fails_verify_and_is_given_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut tampered = message("hello").sign(&Identity::generate()).into_message();
        tampered.body = "tampered".into();
        let back = tampered
            .verify()
            .expect_err("a tampered body does not verify");
        assert_eq!(
            back.body.as_str(),
            "tampered",
            "a tampered body fails verify and is given back"
        );
    }

    #[test]
    fn a_fixture_keeps_the_signature_as_parsed() {
        let _guard = ::habilis_network_test_tracing::init();
        let signed = message("hello").sign(&Identity::generate());
        let wire = signed.serialize().expect("serialize");
        let parsed = Message::parse(wire.as_bytes()).expect("parses");

        let unmodified = Verified::fixture_with_signature(parsed.clone());
        assert_eq!(
            unmodified.serialize().expect("serialize").as_bytes(),
            wire.as_bytes(),
            "the original signature is kept"
        );
        assert!(
            unmodified.into_message().verify().is_ok(),
            "a fixture keeps the signature as parsed"
        );

        let mut tampered = parsed;
        tampered.body = "tampered".into();
        let forged = Verified::fixture_with_signature(tampered);
        let replayed: Message =
            Message::parse(forged.serialize().expect("serialize").as_bytes()).expect("parses");
        assert!(
            replayed.verify().is_err(),
            "a body edited after signing does not verify at the receiver"
        );
    }

    #[test]
    fn verify_canonical_refuses_an_edited_clone() {
        let _guard = ::habilis_network_test_tracing::init();
        let original = message("hello").sign(&Identity::generate()).into_message();
        let (_, canonical) = original
            .clone()
            .verify_canonical()
            .expect("the original verifies");
        assert_eq!(
            canonical,
            original.canonical_bytes(),
            "the canonical bytes are the original's"
        );

        let mut edited = original;
        edited.body = "edited".into();
        assert!(
            edited.clone().verify_canonical().is_err(),
            "an edited clone does not verify, so no proof is made over its bytes"
        );
        assert_ne!(
            edited.canonical_bytes(),
            canonical,
            "an edited clone has different canonical bytes"
        );
    }

    #[test]
    fn verified_serializes_to_the_same_bytes_as_its_message() {
        let _guard = ::habilis_network_test_tracing::init();
        let parsed = Message::parse(SIGNED_WIRE.as_bytes()).expect("the signed literal parses");
        let verified = parsed.verify().expect("the golden signature verifies");
        assert_eq!(
            serde_json::to_string(&verified).expect("a verified message serializes to JSON"),
            SIGNED_WIRE,
            "a verified message serializes to the same bytes as its message"
        );
    }
}

const RECIPIENT_HEX: &str = "ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12";

fn recipient() -> AuthorKey {
    AuthorKey::decode_hex(RECIPIENT_HEX).expect("a lowercase 64-char key")
}

/// A directed frame names its recipient by author key, as 64 lowercase hex digits. The
/// nickname of the author stays a label. Wire change: the `to` of an `app` frame and of a
/// `pong` frame was a nickname.
#[test]
fn a_directed_frame_names_its_recipient_by_key_on_the_wire() {
    let _guard = ::habilis_network_test_tracing::init();
    let tag = AppTag::try_new("app_msg").expect("a valid app tag");
    let app = Message::new_app(
        &sid(),
        &nick("alice"),
        AppFrameParams::new(tag, Some(recipient()), None, MessageBody::from("hi")),
    );
    let wire = String::from_utf8(app.serialize().expect("serialize")).expect("a frame is UTF-8");
    assert!(
        wire.contains(&format!("\"to\":\"{RECIPIENT_HEX}\"")),
        "the app frame names its recipient by key: {wire}"
    );
    let parsed = Message::parse(wire.as_bytes()).expect("the wire form parses");
    assert_eq!(
        sole_addressee(&parsed.kind),
        Some(&recipient()),
        "the parsed frame names the same key"
    );
    let pong = Message::new_pong(&sid(), &nick("alice"), recipient(), &MessageId::random());
    let pong_wire =
        String::from_utf8(pong.serialize().expect("serialize")).expect("a frame is UTF-8");
    assert!(
        pong_wire.contains(&format!("\"to\":\"{RECIPIENT_HEX}\"")),
        "the pong names its recipient by key: {pong_wire}"
    );
}

/// The old form, a nickname as the recipient, is a parse error: a nickname is a label and
/// names no member.
#[test]
fn a_nickname_as_the_recipient_of_a_frame_is_refused_at_parse() {
    let _guard = ::habilis_network_test_tracing::init();
    let pong_probe = format!(r#""probe":"{FIXTURE_ID}","#);
    for (kind, extra) in [
        ("app", r#""tag":"app_msg","#),
        ("pong", pong_probe.as_str()),
    ] {
        let json = format!(
            r#"{{"v":"19.0","id":"{FIXTURE_ID}","type":"{kind}",{extra}"to":"bob","mesh":"{FIXTURE_MESH}","author":"a-b","ts":0,"body":"","ext":{{}}}}"#
        );
        assert!(
            Message::parse(json.as_bytes()).is_err(),
            "a {kind} frame to a nickname parses"
        );
    }
}

/// A frame of another wire version is refused by its version. The frame has a kind that this version
/// does not know, so the parse fails on the kind too: the version is the cause to name.
#[test]
fn a_frame_of_another_version_is_refused_by_its_version_before_its_kind() {
    let _guard = ::habilis_network_test_tracing::init();
    let frame = r#"{"v":"13.0","id":"00000000-0000-0000-0000-000000000001","type":"digest","mesh":"AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A","author":"alice-bot","ts":1700000000,"body":"[]","ext":{}}"#;
    let refused = Message::parse(frame.as_bytes()).expect_err("a frame of another version parses");
    assert!(
        matches!(&refused, MessageError::UnsupportedVersion(version) if version == "13.0"),
        "the 13.0 frame was not refused by its version: {refused:?}"
    );
}

/// The four slice-repair kinds, with their goldens. Each one is unicast and carries a signed `to`.
mod slice_repair_kinds {
    use super::{Message, MessageError, MessageKind, key_of_seed};
    use crate::digest::{DigestEntry, DigestPage, DigestRoot};
    use crate::identity::Identity;
    use crate::{Channel, ContentHash};
    use habilis_network_util::js_number::JsUint;

    fn zero_hash() -> ContentHash {
        ContentHash::decode_hex(&"0".repeat(64)).expect("a hash")
    }

    /// One message of each slice kind, each addressed to the key `4`.
    fn each_kind() -> Vec<MessageKind> {
        let state = DigestRoot::new(zero_hash(), 1).expect("one page");
        let meta = DigestRoot::new(ContentHash::of(b"meta"), 2).expect("two pages");
        let entries = vec![DigestEntry::new(key_of_seed(1), 1, zero_hash())];
        let page = DigestPage::build(&entries, 1, 0, 1).expect("a page of one row");
        vec![
            MessageKind::SliceRoot {
                to: key_of_seed(4),
                state,
                meta,
            },
            MessageKind::SlicePull {
                to: key_of_seed(4),
                channel: Channel::State,
                keys: vec![key_of_seed(1), key_of_seed(2)],
            },
            MessageKind::SlicePageRequest {
                to: key_of_seed(4),
                channel: Channel::Meta,
                index: JsUint::from(3),
            },
            MessageKind::SlicePage {
                to: key_of_seed(4),
                channel: Channel::State,
                page,
            },
        ]
    }

    /// Each kind parses back from its signed frame, and the signature verifies. The type in the
    /// frame is the same text that the display of the kind prints.
    #[test]
    fn each_kind_parses_back_and_verifies() {
        let _guard = ::habilis_network_test_tracing::init();
        for kind in each_kind() {
            let display = kind.to_string();
            let signed = Message::fixture(kind, "{}").sign(&Identity::fixed_secret([7; 32]));
            let bytes = signed
                .serialize()
                .expect("a signed slice frame serializes")
                .into_bytes();
            let wire: serde_json::Value = serde_json::from_slice(&bytes).expect("a frame is JSON");
            assert_eq!(
                wire["type"], display,
                "the wire type of the frame differs from the display of the kind"
            );
            let parsed = Message::parse(&bytes).expect("a slice frame parses back");
            let verified = parsed
                .verify()
                .expect("the signature of a slice frame verifies");
            assert_eq!(
                verified.serialize().expect("serialize").into_bytes(),
                bytes,
                "the parsed frame does not serialize to the same bytes"
            );
        }
    }

    /// A slice kind names its addressee as an author key. A nickname in that place is a parse error.
    #[test]
    fn a_nickname_in_the_addressee_of_a_slice_kind_is_refused_at_parse() {
        let _guard = ::habilis_network_test_tracing::init();
        for kind in each_kind() {
            let display = kind.to_string();
            let frame = Message::fixture(kind, "{}")
                .sign(&Identity::fixed_secret([7; 32]))
                .serialize()
                .expect("a signed slice frame serializes")
                .into_bytes();
            let addressee = key_of_seed(4).to_string();
            let text = String::from_utf8(frame.to_vec()).expect("a frame is text");
            let renamed = text.replacen(&format!(r#""to":"{addressee}""#), r#""to":"bob""#, 1);
            assert_ne!(
                renamed, text,
                "the {display} frame names its addressee in the form it expects"
            );
            let refused = Message::parse(renamed.as_bytes());
            assert!(
                matches!(refused, Err(MessageError::Source { .. })),
                "a {display} frame to a nickname is not refused as a source error: {refused:?}"
            );
        }
    }
}
/// The golden key signs the unsigned fixture to the signed fixture, byte for byte: the signature is
/// deterministic, so this pins the signed bytes as well as the wire form.
#[test]
fn the_golden_key_signs_the_unsigned_fixture_to_the_signed_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    let unsigned = Message::parse(UNSIGNED_WIRE.as_bytes()).expect("the unsigned literal parses");
    let signed = unsigned.sign(&identity::Identity::fixed_secret([7; 32]));
    assert_eq!(
        serde_json::to_string(&super::Wire(&signed)).expect("the signed message has a wire form"),
        SIGNED_WIRE,
        "the golden key does not sign the fixture to the golden wire form"
    );
}

/// A frame of an unknown kind at the current version fails in the JSON, not in the version, and the
/// text names the unknown kind.
#[test]
fn a_frame_of_an_unknown_kind_is_refused_by_its_kind() {
    let _guard = ::habilis_network_test_tracing::init();
    let frame = r#"{"v":"19.0","id":"00000000-0000-0000-0000-000000000001","type":"digest","mesh":"AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A","author":"alice-bot","ts":1700000000,"body":"[]","ext":{}}"#;
    let refused = Message::parse(frame.as_bytes()).expect_err("a digest frame parses");
    assert!(
        matches!(&refused, MessageError::Source { .. })
            && format!("{refused:?}").contains("unknown variant `digest`"),
        "a digest frame at 19.0 was not refused as an unknown kind: {refused:?}"
    );
}
