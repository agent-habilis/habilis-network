//! The rule of the gate for the paths of a connection, on what each path is and not on its address.

/// An open path of a connection to a hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OpenPath {
    /// The path goes through the relay.
    pub(super) relay: bool,
    /// The selector of iroh chose this path for the connection.
    pub(super) selected: bool,
}

impl OpenPath {
    /// Whether a writer sends on a selected path that is not the relay. Nothing selected is not trusted.
    pub(super) fn any_direct_for_writer(paths: impl IntoIterator<Item = Self>) -> bool {
        paths.into_iter().any(|path| path.selected && !path.relay)
    }

    /// Whether a connection that was accepted has an open path that is not the relay, selected or not: iroh
    /// opens paths only from the dialling end, so the accepting end selects none of its own.
    pub(super) fn any_direct_for_inbound(paths: impl IntoIterator<Item = Self>) -> bool {
        paths.into_iter().any(|path| !path.relay)
    }
}

#[cfg(kani)]
mod proofs;
