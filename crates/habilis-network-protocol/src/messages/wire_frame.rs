//! The bytes of a message as they go on a socket. Only a [`Verified`](super::Verified) makes one
//! ([`Verified::serialize`](super::Verified::serialize)), so an unsigned or an authored view cannot
//! reach the wire by type.

use bytes::Bytes;

use super::MessageId;
use crate::AuthorKey;

/// The wire bytes of one signed message. Its fields are private and it has no constructor outside
/// this crate, so a caller that holds one got it from a [`Verified`](super::Verified).
///
/// # Examples
///
/// A frame cannot be built from bytes outside the crate: the fields are private.
///
/// ```compile_fail,E0423
/// use habilis_network_protocol::messages::WireFrame;
///
/// let _ = WireFrame(bytes::Bytes::from_static(b"not signed"));
/// ```
///
/// A frame from a signed message is the passing control:
///
/// ```
/// use habilis_network_protocol::messages::{Message, Verified, WireFrame};
///
/// const SIGNED: &str = r#"{"v":"18.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"H5G8iUJfx5UprXFmpSGLTLpjKU5AGhjQd4pAacY3NSZ6wy72P9wvAdssKcR7B9","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","sig":"6f65d6bd27ae8cc52b7c8c4466b36ee8313d9cb1dca0408cb12e843391586457d96d4ec301a204e602af1c7c1caa3e5918522df3ad847150e2818da6d67dc105","ext":{}}"#;
///
/// let verified: Verified = Message::parse(SIGNED.as_bytes()).unwrap().verify().unwrap();
/// let frame: WireFrame = verified.serialize().unwrap();
/// assert_eq!(frame.as_bytes(), SIGNED.as_bytes());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame {
    bytes: Bytes,
    live_broadcast: Option<(AuthorKey, MessageId)>,
}

impl WireFrame {
    /// The frame for `bytes` that a [`Verified`](super::Verified) serialized, together with the
    /// signing author key and message id when the message is an undirected live broadcast.
    pub(crate) fn new(bytes: Bytes, live_broadcast: Option<(AuthorKey, MessageId)>) -> Self {
        Self {
            bytes,
            live_broadcast,
        }
    }

    /// The door for a test that must put exact bytes on the wire: an unsigned frame, or a
    /// malformed one. No engine-made frame can be either, so the adversarial suite needs this.
    ///
    /// It exists in unit tests and in any build that enables `test-fixtures`. A release binary must
    /// not enable that feature, because the door would let it send bytes that no signed message
    /// produced.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub fn fixture_raw(bytes: Bytes) -> Self {
        Self {
            bytes,
            live_broadcast: None,
        }
    }

    /// The author key that signed this frame when it is an undirected frame of a live kind
    /// (`MessageKind::is_live_kind` and no sole addressee). Directed frames, non-live kinds
    /// (`PeerInfo`, `State`, `Meta`, `LinkState`, `Left`), and raw test fixtures return `None`.
    ///
    /// # Examples
    ///
    /// An undirected signed `Alive` frame carries its author key, while a `PeerInfo` frame
    /// returns `None`.
    ///
    /// ```
    /// use habilis_network_protocol::identity::Identity;
    /// use habilis_network_protocol::messages::{Message, MessageBody};
    /// use habilis_network_protocol::{MeshId, Nickname};
    ///
    /// let identity = Identity::generate();
    /// let mesh = MeshId::try_new("H5G8iUJfx5UprXFmpSGLTLpjKU5AGhjQd4pAacY3NSZ6wy72P9wvAdssKcR7B9")
    ///     .expect("valid mesh");
    /// let author = Nickname::try_new("alice").expect("valid nickname");
    /// let alive = Message::new_alive(&mesh, &author)
    ///     .sign(&identity)
    ///     .serialize()
    ///     .expect("serialize alive");
    /// assert_eq!(alive.live_broadcast_author(), Some(identity.author_key()));
    ///
    /// let peer_body = MessageBody::try_new("{}").expect("valid body");
    /// let peer_info = Message::new_peer_info(&mesh, &author, peer_body)
    ///     .sign(&identity)
    ///     .serialize()
    ///     .expect("serialize peer info");
    /// assert_eq!(peer_info.live_broadcast_author(), None);
    /// ```
    #[must_use]
    pub fn live_broadcast_author(&self) -> Option<AuthorKey> {
        self.live_broadcast.as_ref().map(|(author, _)| *author)
    }

    /// The message id of this frame when it is an undirected frame of a live kind
    /// (`MessageKind::is_live_kind` and no sole addressee). Directed frames, non-live kinds
    /// (`PeerInfo`, `State`, `Meta`, `LinkState`, `Left`), and raw test fixtures return `None`.
    ///
    /// # Examples
    ///
    /// An undirected signed `Alive` frame carries its message id, while a `PeerInfo` frame returns
    /// `None`.
    ///
    /// ```
    /// use habilis_network_protocol::identity::Identity;
    /// use habilis_network_protocol::messages::{Message, MessageBody};
    /// use habilis_network_protocol::{MeshId, Nickname};
    ///
    /// let identity = Identity::generate();
    /// let mesh = MeshId::try_new("H5G8iUJfx5UprXFmpSGLTLpjKU5AGhjQd4pAacY3NSZ6wy72P9wvAdssKcR7B9")
    ///     .expect("valid mesh");
    /// let author = Nickname::try_new("alice").expect("valid nickname");
    /// let alive_signed = Message::new_alive(&mesh, &author).sign(&identity);
    /// let alive = alive_signed.serialize().expect("serialize alive");
    /// assert_eq!(alive.live_broadcast_id(), Some(&alive_signed.id));
    ///
    /// let peer_body = MessageBody::try_new("{}").expect("valid body");
    /// let peer_info = Message::new_peer_info(&mesh, &author, peer_body)
    ///     .sign(&identity)
    ///     .serialize()
    ///     .expect("serialize peer info");
    /// assert_eq!(peer_info.live_broadcast_id(), None);
    /// ```
    #[must_use]
    pub fn live_broadcast_id(&self) -> Option<&MessageId> {
        self.live_broadcast.as_ref().map(|(_, id)| id)
    }

    /// The number of bytes on the wire.
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the frame has no bytes. Never true for a frame a `Verified` made.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The bytes, for a consumer that writes them.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The bytes as a `Bytes`, for a consumer that hands them to a socket.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::WireFrame;
    use crate::identity::Identity;
    use crate::messages::{AppFrameParams, AppTag, Message, MessageBody, MessageId, MessageKind};
    use crate::{AuthorKey, MeshId, Nickname};

    #[test]
    fn a_fixture_frame_carries_exactly_the_bytes_it_was_given() {
        let raw: &[u8] = b"\xff not a signed message \x00";
        let frame = WireFrame::fixture_raw(Bytes::copy_from_slice(raw));
        assert_eq!(
            frame.as_bytes(),
            raw,
            "a fixture frame keeps exactly the bytes it was given"
        );
        assert_eq!(
            frame.live_broadcast_author(),
            None,
            "a raw fixture frame carries no live broadcast author"
        );
        assert_eq!(
            frame.live_broadcast_id(),
            None,
            "a raw fixture frame carries no live broadcast id"
        );
    }

    #[test]
    fn only_undirected_live_frames_carry_a_live_broadcast_author() {
        let identity = Identity::generate();
        let own = identity.author_key();
        let mesh = MeshId::from("test");
        let author = Nickname::try_new("alice").expect("valid nickname");
        let peer = AuthorKey::from([7u8; 32]);
        let tag = AppTag::try_new("chat").expect("valid tag");

        let live_undirected = [
            Message::new_alive(&mesh, &author),
            Message::new_joined(&mesh, &author),
            Message::new_ping(&mesh, &author),
            Message::new_app(
                &mesh,
                &author,
                AppFrameParams::new(tag.clone(), None, None, MessageBody::from("hi")),
            ),
        ];
        for message in live_undirected {
            let signed = message.sign(&identity);
            let frame = signed.serialize().expect("serialize");
            assert_eq!(
                frame.live_broadcast_author(),
                Some(own),
                "undirected live frame must carry its signer"
            );
            assert_eq!(
                frame.live_broadcast_id(),
                Some(&signed.id),
                "undirected live frame must carry its message id"
            );
        }

        let excluded = [
            Message::new_left(&mesh, &author),
            Message::new_peer_info(&mesh, &author, MessageBody::from("{}")),
            Message::new_state(&mesh, &author, MessageBody::from("{}")),
            Message::new_frame(&mesh, &author, MessageKind::Meta, MessageBody::from("{}")),
            Message::new_link_state(&mesh, &author, MessageBody::from("{}")),
            Message::new_pong(&mesh, &author, peer, &MessageId::random()),
            Message::new_app(
                &mesh,
                &author,
                AppFrameParams::new(tag, Some(peer), None, MessageBody::from("direct")),
            ),
        ];
        for message in excluded {
            let frame = message.sign(&identity).serialize().expect("serialize");
            assert_eq!(
                frame.live_broadcast_author(),
                None,
                "directed or non-live frame must not carry a live broadcast author"
            );
            assert_eq!(
                frame.live_broadcast_id(),
                None,
                "directed or non-live frame must not carry a live broadcast id"
            );
        }
    }
}
