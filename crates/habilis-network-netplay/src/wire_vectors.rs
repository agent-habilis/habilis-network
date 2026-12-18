//! The wire forms of the session, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! Every integer of the netplay JSON is at most 2^53 - 1, so a peer that reads numbers as doubles (a browser) reads it exactly: the `checksum`
//! of the wire is the 53 bits that the session folds a game's checksum to, and the epoch, the session id and the two clocks of a quality
//! report are bounded the same way. A row names a fixture, holds its text, and builds the value from fixed inputs. A row that fails
//! prints the text it got, to paste into the fixture, with a line in `WIRE-CHANGES.md`.

use habilis_network::protocol::js_int;

use crate::frame::Frame;
use crate::test_game::TestInput;
use crate::transport::{Body, InputPacket, Message};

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

/// The session nonce of every row: `0xabcd_1234`.
const MAGIC: u32 = 0xabcd_1234;

fn message(body: Body<TestInput>) -> Message<TestInput> {
    Message { magic: MAGIC, body }
}

const MESSAGES: &[Row<Message<TestInput>>] = &[
    Row {
        file: "message-sync-request.json",
        text: include_str!("../wire-vectors/message-sync-request.json"),
        value: || message(Body::SyncRequest { token: 7 }),
    },
    Row {
        file: "message-sync-reply.json",
        text: include_str!("../wire-vectors/message-sync-reply.json"),
        value: || message(Body::SyncReply { token: 7 }),
    },
    Row {
        file: "message-input-no-ack.json",
        text: include_str!("../wire-vectors/message-input-no-ack.json"),
        value: || {
            message(Body::Input(InputPacket {
                start_frame: Frame::new(5),
                ack_frame: None,
                inputs: vec![TestInput(7)],
            }))
        },
    },
    Row {
        file: "message-input-ack.json",
        text: include_str!("../wire-vectors/message-input-ack.json"),
        value: || {
            message(Body::Input(InputPacket {
                start_frame: Frame::new(5),
                ack_frame: Some(Frame::new(4)),
                inputs: vec![TestInput(7), TestInput(8)],
            }))
        },
    },
    Row {
        file: "message-input-ack-none.json",
        text: include_str!("../wire-vectors/message-input-ack-none.json"),
        value: || message(Body::InputAck { ack_frame: None }),
    },
    Row {
        file: "message-input-ack-some.json",
        text: include_str!("../wire-vectors/message-input-ack-some.json"),
        value: || {
            message(Body::InputAck {
                ack_frame: Some(Frame::new(4)),
            })
        },
    },
    Row {
        file: "message-quality-report.json",
        text: include_str!("../wire-vectors/message-quality-report.json"),
        value: || {
            message(Body::QualityReport {
                frame_advantage: -3,
                ping: 1_234_567,
            })
        },
    },
    Row {
        file: "message-quality-reply.json",
        text: include_str!("../wire-vectors/message-quality-reply.json"),
        value: || message(Body::QualityReply { pong: 1_234_567 }),
    },
    Row {
        file: "message-checksum-at-the-bound.json",
        text: include_str!("../wire-vectors/message-checksum-at-the-bound.json"),
        value: || {
            message(Body::Checksum {
                frame: Frame::new(8),
                checksum: js_int::MAX_SAFE_INTEGER,
            })
        },
    },
    Row {
        file: "message-keep-alive.json",
        text: include_str!("../wire-vectors/message-keep-alive.json"),
        value: || message(Body::KeepAlive),
    },
];

/// The fixture of each kind of body by a match with no wildcard: a new kind fails to compile until it has a vector. A kind with two shapes
/// (an ack that is there or not) names the one that is the model of the kind.
fn vector_of(body: &Body<TestInput>) -> &'static str {
    match body {
        Body::SyncRequest { .. } => "message-sync-request.json",
        Body::SyncReply { .. } => "message-sync-reply.json",
        Body::Input(_) => "message-input-ack.json",
        Body::InputAck { .. } => "message-input-ack-some.json",
        Body::QualityReport { .. } => "message-quality-report.json",
        Body::QualityReply { .. } => "message-quality-reply.json",
        Body::Checksum { .. } => "message-checksum-at-the-bound.json",
        Body::KeepAlive => "message-keep-alive.json",
    }
}

#[test]
fn a_message_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in MESSAGES {
        let fixture = line(text);
        let value = value();

        let written = serde_json::to_string(&value).expect("a message serializes");
        assert_eq!(
            written, fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );

        let read: Message<TestInput> =
            serde_json::from_str(fixture).expect("the fixture is a message");
        let Message { magic, body } = read;
        let Message {
            magic: want_magic,
            body: want_body,
        } = value;
        assert_eq!(magic, want_magic, "{file}: magic");
        assert_eq!(body, want_body, "{file}: body");
    }
}

/// Every kind of body has a row that is its model.
#[test]
fn every_kind_of_body_has_a_row() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, value, .. } in MESSAGES {
        let model = vector_of(&value().body);
        assert!(
            MESSAGES.iter().any(|row| row.file == model),
            "{file}: the model of its kind, {model}, is a row"
        );
    }
}

/// A number above the largest integer that a `JavaScript` number holds is not a value of the wire, for the checksum and for the two clocks of a
/// quality report: it is refused as it is read, and a writer cannot write it.
#[test]
fn a_number_past_the_bound_is_refused_on_the_wire() {
    let _guard = ::habilis_network_test_tracing::init();
    let past = js_int::MAX_SAFE_INTEGER + 1;
    let texts = [
        format!(r#"{{"magic":1,"body":{{"Checksum":{{"frame":8,"checksum":{past}}}}}}}"#),
        format!(
            r#"{{"magic":1,"body":{{"QualityReport":{{"frame_advantage":0,"ping":{past}}}}}}}"#
        ),
        format!(r#"{{"magic":1,"body":{{"QualityReply":{{"pong":{past}}}}}}}"#),
    ];
    for text in &texts {
        let read: Result<Message<TestInput>, _> = serde_json::from_str(text);
        assert!(read.is_err(), "read: {text}");
    }
    let bodies = [
        Body::Checksum {
            frame: Frame::new(8),
            checksum: past,
        },
        Body::QualityReport {
            frame_advantage: 0,
            ping: past,
        },
        Body::QualityReply { pong: past },
    ];
    for body in bodies {
        assert!(
            serde_json::to_string(&message(body)).is_err(),
            "a writer cannot write a number past the bound"
        );
    }
}
