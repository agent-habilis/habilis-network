//! The bytes of a message as they go on a socket. Only a [`Verified`](super::Verified) makes one
//! ([`Verified::serialize`](super::Verified::serialize)), so an unsigned or an authored view cannot
//! reach the wire by type.

use bytes::Bytes;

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
/// const SIGNED: &str = r#"{"v":"19.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"5cae8d758ff71d43904f7a9b943181c1c1a62b4248f4bba8d1a48d75c0d4f127","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","sig":"30a009949ea681ae956be1ccb682790dbdb112d5f5dfc405c01a4a8672241a742f1856aa304cd5837b715d6ad2a6e2bcf9dc125833547ae6106ccf704a52e508","mproof":"5ab05856ea7aafb1f619137553f69bc31e353939d4137d169e3c211323161cd4","ext":{}}"#;
///
/// let verified: Verified = Message::parse(SIGNED.as_bytes()).unwrap().verify().unwrap();
/// let frame: WireFrame = verified.serialize().unwrap();
/// assert_eq!(frame.as_bytes(), SIGNED.as_bytes());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame(Bytes);

impl WireFrame {
    /// The frame for `bytes` that a [`Verified`](super::Verified) serialized.
    pub(crate) fn new(bytes: Bytes) -> Self {
        Self(bytes)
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
        Self(bytes)
    }

    /// The number of bytes on the wire.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the frame has no bytes. Never true for a frame a `Verified` made.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The bytes, for a consumer that writes them.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes as a `Bytes`, for a consumer that hands them to a socket.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0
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
