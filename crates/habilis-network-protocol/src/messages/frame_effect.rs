//! What a frame does to the mesh when a member sends it.

use super::MessageKind;

/// Whether a frame writes to the mesh in the name of its sender.
///
/// # Examples
///
/// A broadcast of an application writes, and a presence frame does not.
///
/// ```
/// use habilis_network_protocol::messages::{FrameEffect, MessageKind, PresenceSubtype};
///
/// assert_eq!(FrameEffect::of(&MessageKind::Meta), FrameEffect::Write);
/// let alive = MessageKind::Presence { subtype: PresenceSubtype::Alive };
/// assert_eq!(FrameEffect::of(&alive), FrameEffect::Plumbing);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FrameEffect {
    /// A broadcast of an application, a `state` slice or a `meta` slice.
    Write,
    /// Every other frame: the engine's own traffic, and a frame directed to one member.
    Plumbing,
}

impl FrameEffect {
    /// The effect of a frame of `kind`.
    #[must_use]
    pub fn of(kind: &MessageKind) -> Self {
        if matches!(
            kind,
            MessageKind::App { to: None, .. } | MessageKind::State | MessageKind::Meta
        ) {
            Self::Write
        } else {
            Self::Plumbing
        }
    }
}
