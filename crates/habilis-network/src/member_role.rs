//! What a member does in a mesh.

use habilis_network_protocol::messages::FrameEffect;
use serde::{Deserialize, Serialize};

/// What a member does in a mesh. The role is fixed for the run of a node.
///
/// An observer reads the mesh and writes nothing to it. It sends no link vector, so no route goes
/// through it, and it never serves the rendezvous. Its application sends no broadcast and changes no
/// `state` or `meta`: each of those calls fails with [`SendError::Observer`](crate::runtime::SendError::Observer).
/// A frame directed to one member still goes out. It says that it is an observer in its `PeerInfo`,
/// and the other members drop a `state` or `meta` slice that it writes.
///
/// # Examples
///
/// A node is a normal member unless its options say otherwise.
///
/// ```
/// use habilis_network::runtime::MemberRole;
///
/// assert_eq!(MemberRole::default(), MemberRole::Member);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum MemberRole {
    /// A member that takes its full part in the mesh.
    #[default]
    Member,
    /// A member that only reads.
    Observer,
}

impl MemberRole {
    /// Whether this is the role of a normal member.
    #[must_use]
    pub fn is_member(&self) -> bool {
        *self == Self::Member
    }

    /// Whether this is the role of an observer.
    #[must_use]
    pub fn is_observer(&self) -> bool {
        *self == Self::Observer
    }

    /// Whether a member of this role must not send a frame with `effect`.
    pub(crate) fn refuses(self, effect: FrameEffect) -> bool {
        self.is_observer() && effect == FrameEffect::Write
    }
}
