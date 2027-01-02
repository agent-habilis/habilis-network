//! The bytes of a message as they go on a socket. Only a [`Verified`](super::Verified) makes one
//! ([`Verified::serialize`](super::Verified::serialize)), so an unsigned or an authored view cannot
//! reach the wire by type.

use bytes::Bytes;

use super::FrameEffect;

/// The wire bytes of one signed message. Its field is private and it has no constructor outside
/// this crate, so a caller that holds one got it from a [`Verified`](super::Verified).
///
/// # Examples
///
/// A frame cannot be built from bytes outside the crate: the field is private.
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
/// const SIGNED: &str = r#"{"v":"19.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"AomebMS9JYMUdfGpGdp6ZM0YXJQGYkGK5154X911iBd_BHRlc3QCAAAHGvHK1A","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","sig":"fb4e37978fdcb0753b04459093f857535a6544f61b4601c59adaeff2fed833f5d52c06a21393f023cb22d7f180042b5cea584a25c1b26ba9487c65627ea5c80a","ext":{}}"#;
///
/// let verified: Verified = Message::parse(SIGNED.as_bytes()).unwrap().verify().unwrap();
/// let frame: WireFrame = verified.serialize().unwrap();
/// assert_eq!(frame.as_bytes(), SIGNED.as_bytes());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame {
    bytes: Bytes,
    effect: FrameEffect,
}

impl WireFrame {
    /// The frame for `bytes` that a [`Verified`](super::Verified) serialized.
    pub(crate) fn new(bytes: Bytes, effect: FrameEffect) -> Self {
        Self { bytes, effect }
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
        Self::new(bytes, FrameEffect::Plumbing)
    }

    /// What the frame does to the mesh when a member sends it.
    #[must_use]
    pub fn effect(&self) -> FrameEffect {
        self.effect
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

    #[test]
    fn a_fixture_frame_carries_exactly_the_bytes_it_was_given() {
        let raw: &[u8] = b"\xff not a signed message \x00";
        let frame = WireFrame::fixture_raw(Bytes::copy_from_slice(raw));
        assert_eq!(
            frame.as_bytes(),
            raw,
            "a fixture frame keeps exactly the bytes it was given"
        );
    }
}
