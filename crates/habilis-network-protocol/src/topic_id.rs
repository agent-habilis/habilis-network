//! The gossip topic identifier, as bytes.
//!
//! iroh-gossip has its own `TopicId`. This crate keeps a byte-shaped
//! identifier of 32 bytes instead, so `habilis-network-protocol` builds with
//! no iroh-gossip, iroh, tokio or QUIC.
//!
//! `habilis-network` converts at the gossip boundary (`daemon::setup`),
//! which is the only place that needs the iroh-gossip type.

use std::fmt;
/// A gossip topic: the 32 bytes derived from a mesh's seed, name and config by
/// `crypto::derive_topic_id`.
///
/// # Examples
///
/// A topic keeps its 32 bytes, and the bytes come back unchanged.
///
/// ```
/// use habilis_network_protocol::TopicId;
///
/// let topic = TopicId::from_bytes([1u8; 32]);
/// assert_eq!(topic.as_bytes(), &[1u8; 32]);
/// assert_eq!(topic.to_bytes(), [1u8; 32]);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicId([u8; 32]);

impl TopicId {
    /// Wrap 32 raw bytes.
    #[must_use]
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The raw bytes, borrowed.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// The raw bytes, owned — what the conversion to iroh-gossip's `TopicId`
    /// consumes.
    #[must_use]
    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }
}

// Hex, matching how iroh-gossip's `TopicId` renders. A derived `Debug` would
// print a 32-element byte array instead, which is unreadable in a log line and
// would silently churn the pinned golden in `meshes::mesh_tests`.
impl fmt::Debug for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TopicId({self})")
    }
}

impl fmt::Display for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in &self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl From<[u8; 32]> for TopicId {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl From<TopicId> for [u8; 32] {
    fn from(topic: TopicId) -> Self {
        topic.0
    }
}

#[cfg(test)]
mod tests {
    use super::TopicId;

    /// The bytes of a topic come back unchanged, owned and borrowed, whatever they are.
    #[test]
    fn a_topic_keeps_its_bytes() {
        let mut bytes = [0u8; 32];
        for (at, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::try_from(at).expect("32 fits a byte") + 2;
        }
        let topic = TopicId::from_bytes(bytes);

        assert_eq!(topic.to_bytes(), bytes, "owned bytes");
        assert_eq!(topic.as_bytes(), &bytes, "borrowed bytes");
    }
}
