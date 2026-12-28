//! The engine's surfacings, in a vocabulary a consumer outside Rust can switch
//! on.

use std::sync::Arc;

use crate::embed::{JoinStall, NodeEvent, NodeSink};
use crate::protocol::{MessageKind, PresenceSubtype};
use serde::Serialize;

use crate::util::js_number::JsUint;
use tokio::sync::mpsc;

/// What a consumer is told, as it happens.
///
/// Serialized to JSON and handed across whatever boundary the consumer has — the
/// convention `chat-web` and `light-cycles-web` already use, and cheap here
/// because these are lifecycle events rather than frames. Message payloads
/// deliberately do *not* ride this channel: base64 inside JSON for every frame
/// would inflate every byte on the mesh by a third to hand it to a language that
/// already has a byte array.
///
/// # Examples
///
/// A membership event says what happened to the mesh, such as the member being ready.
///
/// ```
/// use habilis_network::membership::MembershipEvent;
///
/// let event = MembershipEvent::Ready {
///     mesh: "chat".to_owned(),
///     name: "chat".to_owned(),
///     nick: "alice".to_owned(),
/// };
/// assert!(matches!(event, MembershipEvent::Ready { .. }));
/// ```
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MembershipEvent {
    /// The daemon is ready.
    Ready {
        /// The mesh id, as text.
        mesh: String,
        /// The name of the mesh.
        name: String,
        /// The nickname of the member.
        nick: String,
    },
    /// A member joined.
    Joined {
        /// The nickname of the member.
        nick: String,
        /// The key of the member: 64 lowercase hex digits. Two members can share a nickname.
        key: String,
    },
    /// A member left.
    Left {
        /// The nickname of the member.
        nick: String,
        /// The key of the member: 64 lowercase hex digits. Two members can share a nickname.
        key: String,
    },
    /// Heartbeat-evicted past `ALIVE_TIMEOUT`. Deliberately **not** `left`:
    /// the peer is still in the roster with `quiet: true`, and folding the two
    /// together would desync a consumer's mirror from the roster it can read
    /// back.
    Quiet {
        /// The nickname of the member.
        nick: String,
        /// The key of the member: 64 lowercase hex digits. Two members can share a nickname.
        key: String,
        /// Seconds since the member was last heard from.
        last_seen_secs_ago: JsUint,
    },
    /// A member came back.
    Returned {
        /// The nickname of the member.
        nick: String,
        /// The key of the member: 64 lowercase hex digits. Two members can share a nickname.
        key: String,
    },
    /// This node joined and has no link to a member yet. See [`NodeEvent::JoinStalled`].
    JoinStalled {
        /// Why there is no link.
        cause: JoinStall,
        /// What is wrong and what to check, for people.
        text: String,
    },
    /// The shared state changed.
    StateChanged {
        /// The channel of the write.
        channel: String,
        /// The author of the write.
        author: String,
        /// The shared document after the write.
        document: serde_json::Value,
        /// Whether the write is this member's own.
        is_self: bool,
    },
    /// An informational line.
    Info {
        /// The line to show.
        text: String,
    },
    /// An error line.
    Error {
        /// The line to show.
        text: String,
    },
}

/// Map one engine surfacing onto the consumer vocabulary. `None` for a surfacing
/// there is no API for — `PingReport`, since nothing here starts a ping round, and
/// `Superseded`, since a node here has no state path, so no other node has its member key.
///
/// No `_ =>` arm: `clippy::wildcard_enum_match_arm` is a workspace warn, so a
/// new [`NodeEvent`] variant fails this build instead of vanishing.
fn classify(event: NodeEvent) -> Option<MembershipEvent> {
    match event {
        NodeEvent::Ready {
            mesh,
            name,
            nickname,
        } => {
            let mesh = mesh.as_str().to_owned();
            let name = name.as_str().to_owned();
            Some(MembershipEvent::Ready {
                mesh,
                name,
                nick: nickname.to_string(),
            })
        }
        NodeEvent::Presence { message, peer, .. } => {
            // The engine emits this for a peer's own `joined` frame, for a
            // `Left`, and — the reliable case — for the *first frame of any
            // kind* from a peer it has not surfaced yet, since a one-shot
            // `joined` broadcast can be lost in the convergence window. See
            // `crates/habilis-network/src/lifecycle/mod.rs`. A `matches!` splits them; a
            // `match` would need a wildcard over every `MessageKind`.
            let nick = message.author.to_string();
            let key = peer.to_string();
            Some(
                if matches!(
                    message.kind,
                    MessageKind::Presence {
                        subtype: PresenceSubtype::Left
                    }
                ) {
                    MembershipEvent::Left { nick, key }
                } else {
                    MembershipEvent::Joined { nick, key }
                },
            )
        }
        NodeEvent::PeerTimeout {
            nickname,
            key,
            last_seen_secs_ago,
        } => Some(MembershipEvent::Quiet {
            nick: nickname.to_string(),
            key: key.to_string(),
            last_seen_secs_ago: JsUint::saturating(last_seen_secs_ago),
        }),
        NodeEvent::PeerReturn { nickname, key } => Some(MembershipEvent::Returned {
            nick: nickname.to_string(),
            key: key.to_string(),
        }),
        NodeEvent::JoinStalled { cause, topic } => Some(MembershipEvent::JoinStalled {
            cause,
            text: cause.message(topic).to_owned(),
        }),
        NodeEvent::StateChanged {
            channel,
            event,
            document,
            is_self,
        } => Some(MembershipEvent::StateChanged {
            channel: channel.label().to_owned(),
            author: event.author.to_string(),
            document,
            is_self,
        }),
        NodeEvent::Info(text) => Some(MembershipEvent::Info { text }),
        NodeEvent::Error(text) => Some(MembershipEvent::Error { text }),
        NodeEvent::NicknameHeld(refusal) => Some(MembershipEvent::Error {
            text: refusal.to_string(),
        }),
        NodeEvent::PingReport { .. }
        | NodeEvent::Superseded { .. }
        | NodeEvent::WaitsForEarlierRun { .. } => None,
    }
}

/// A [`NodeSink`] that serializes each surfacing and pushes it onto a channel.
///
/// The indirection is forced rather than chosen. `NodeSink` is `Send + Sync`
/// with a synchronous `emit`, and a browser's `js_sys::Function` is neither, so
/// a sink destined for one physically cannot hold it. A `String` on a channel
/// *is* `Send`, and the drain lives on the other side, where JS values are
/// legal. Off wasm32 the same type works unchanged, which is why it is here and
/// not in the browser crate.
#[derive(Debug)]
struct JsonSink {
    events: mpsc::UnboundedSender<String>,
}

impl NodeSink for JsonSink {
    fn emit(&self, event: NodeEvent) {
        let Some(event) = classify(event) else {
            return;
        };
        match serde_json::to_string(&event) {
            Ok(json) => {
                // A closed receiver means the consumer went away first. There is
                // nowhere to report that from inside `emit`, and nothing to do
                // about it.
                let _ = self.events.send(json);
            }
            Err(error) => tracing::warn!(
                target: "crate::messages",
                %error,
                "dropping an unserializable node event"
            ),
        }
    }
}

/// A sink plus the queue it fills.
///
/// Unbounded, unlike the frame queue: dropping an app frame costs one
/// message, where dropping a `left` leaves a phantom peer in the consumer's
/// mirror forever. Events are small and rare.
///
/// # Examples
///
/// A new JSON sink has no event waiting.
///
/// ```
/// use habilis_network::membership::json_sink;
///
/// let (_sink, mut events) = json_sink();
/// assert!(events.try_recv().is_err());
/// ```
#[must_use]
// the caller passes this Arc to join, which takes a shared sink
pub fn json_sink() -> (Arc<impl NodeSink>, mpsc::UnboundedReceiver<String>) {
    let (events, queue) = mpsc::unbounded_channel();
    // the sink is shared with the caller, which passes it to join
    (Arc::new(JsonSink { events }), queue)
}

#[cfg(test)]
mod tests {
    use crate::embed::{JoinStall, NodeEvent, NodeSink};
    use crate::membership;
    use crate::protocol::js_number::MAX_SAFE_INTEGER;
    use crate::protocol::{Identity, MeshId, Message, Nickname};
    use crate::util::js_number::JsUint;

    /// The JSON that the sink queues for `event`.
    fn emitted(event: NodeEvent) -> serde_json::Value {
        let (sink, mut queue) = membership::json_sink();
        sink.emit(event);
        let json = queue.try_recv().expect("the sink queued the event");
        serde_json::from_str(&json).expect("the event is JSON")
    }

    /// The age of a quiet member goes to `JavaScript` as a plain number: above the largest exact integer it reads as it.
    #[test]
    fn the_age_of_a_quiet_member_above_the_largest_javascript_integer_serializes_as_the_bound() {
        let event = super::MembershipEvent::Quiet {
            nick: "bob".to_owned(),
            key: "aa".repeat(32),
            last_seen_secs_ago: JsUint::saturating(u64::MAX),
        };

        let json = serde_json::to_value(&event).expect("an event serializes");

        assert_eq!(
            json["last_seen_secs_ago"],
            serde_json::json!(MAX_SAFE_INTEGER),
            "the age saturates at the bound"
        );
    }

    #[test]
    fn each_cause_of_a_stalled_join_is_queued_as_json() {
        for (cause, name) in [
            (JoinStall::NoRelay, "no_relay"),
            (JoinStall::HolderFull, "holder_full"),
            (JoinStall::NobodyAnswered, "nobody_answered"),
            (JoinStall::NoPath, "no_path"),
        ] {
            let json = emitted(NodeEvent::JoinStalled { cause, topic: true });
            assert_eq!(
                json,
                serde_json::json!({
                    "kind": "join_stalled",
                    "cause": name,
                    "text": cause.message(true),
                }),
                "the JSON of {name}"
            );
        }
    }

    /// A nickname is a label that two live peers can share, so an event that names a peer by its
    /// nickname alone cannot tell the two apart. Each event about a peer carries its key.
    #[test]
    fn each_event_about_a_peer_names_its_key() {
        let identity = Identity::generate();
        let key = identity.author_key();
        let hex: String = key.to_string();
        let nickname = Nickname::from("twin");
        let mesh = MeshId::from("test");
        let joined = Message::new_joined(&mesh, &nickname).sign(&identity);
        let left = Message::new_left(&mesh, &nickname).sign(&identity);
        let events: [(&str, NodeEvent); 4] = [
            (
                "joined",
                NodeEvent::Presence {
                    message: Box::new(joined.authored()),
                    peer: key,
                    synthetic: false,
                },
            ),
            (
                "left",
                NodeEvent::Presence {
                    message: Box::new(left.authored()),
                    peer: key,
                    synthetic: false,
                },
            ),
            (
                "quiet",
                NodeEvent::PeerTimeout {
                    nickname: nickname.clone(),
                    key,
                    last_seen_secs_ago: 95,
                },
            ),
            ("returned", NodeEvent::PeerReturn { nickname, key }),
        ];
        for (kind, event) in events {
            let json = emitted(event);
            assert_eq!(json["kind"].as_str(), Some(kind), "the kind of the event");
            assert_eq!(
                json["key"].as_str(),
                Some(hex.as_str()),
                "the {kind} event does not name the key: {json}"
            );
            assert_eq!(
                json["nick"].as_str(),
                Some("twin"),
                "the {kind} event lost its nickname: {json}"
            );
        }
    }
}

#[cfg(test)]
mod wire_vectors;
