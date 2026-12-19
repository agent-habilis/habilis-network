//! What becomes of a frame that passed the signature check, before the roster sees it.

/// What the dedup of a frame says. It is read last, and only for a frame of our own mesh that is not our own
/// echo, because reading it marks a plain frame as seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Dedup {
    /// A shard of a split body: it stays out of the seen set, so a reaped group completes when a shard is served again.
    Shard {
        /// The group of the shard was surfaced already.
        group_done: bool,
    },
    /// A slice that answers a pull of this node: it skips the seen set, because the store takes it once.
    Pulled,
    /// Any other frame: whether the seen set held it, which marks it seen.
    Plain {
        /// A copy of this frame was seen.
        seen: bool,
    },
}

/// The fate of a frame before the roster gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IngestGate {
    /// The echo of a frame that this node signed.
    Own,
    /// A frame stamped with another mesh id.
    OtherMesh,
    /// A copy of a frame that was seen: it counts as a repeat and goes no further.
    Repeat,
    /// A shard of a group that was surfaced already: it goes no further and is no sighting of its author.
    DoneGroup,
    /// A new frame: the roster gate reads it.
    Fresh {
        /// The frame is a slice that answers a pull of this node.
        pulled: bool,
    },
}

impl IngestGate {
    /// The fate of a frame. The order is the order of the checks: our own echo, then the mesh, then the dedup, which `dedup`
    /// reads only if both pass, because it has an effect: it marks a plain frame as seen. A pulled answer is never a repeat,
    /// and a shard is never a repeat by the seen set: only its group can be done.
    pub(super) fn of(own: bool, mesh_is_ours: bool, dedup: impl FnOnce() -> Dedup) -> Self {
        if own {
            Self::Own
        } else if !mesh_is_ours {
            Self::OtherMesh
        } else {
            match dedup() {
                Dedup::Plain { seen: true } => Self::Repeat,
                Dedup::Shard { group_done: true } => Self::DoneGroup,
                Dedup::Pulled => Self::Fresh { pulled: true },
                Dedup::Plain { seen: false } | Dedup::Shard { group_done: false } => {
                    Self::Fresh { pulled: false }
                }
            }
        }
    }
}

#[cfg(kani)]
mod proofs;
