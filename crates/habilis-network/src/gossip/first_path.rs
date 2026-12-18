//! The choice of the endpoint that an answer goes to.

/// The first of the candidate endpoints that is not the rendezvous, in the order of the candidates. The
/// rendezvous is the identity of a beacon, and it is no path to a member: it is left out of each candidate
/// before the choice, so a candidate that is the rendezvous never hides the one after it.
pub(super) fn first_path<Node: Eq + Copy>(
    candidates: impl IntoIterator<Item = Option<Node>>,
    rendezvous: Option<Node>,
) -> Option<Node> {
    candidates
        .into_iter()
        .flatten()
        .find(|node| Some(*node) != rendezvous)
}

#[cfg(kani)]
mod proofs;
