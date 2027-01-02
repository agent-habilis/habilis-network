//! Whom a signal acceptor answers.

use iroh::EndpointId;

#[cfg(feature = "multihop")]
use crate::transport::underlay_webrtc::Allowed;

/// The peers whose offers a [`WebRtcSignalAcceptor`](super::WebRtcSignalAcceptor) takes. An offer of any other peer
/// gets a refusal and ends no session. The acceptor holds the rule, so no gate around it can miss a step.
#[derive(Debug, Clone)]
pub(crate) enum Answers {
    Everyone,
    /// The plane of the underlay. A signal proves the underlay id and nothing more, and the signed link vector of a
    /// neighbor is what binds that id to a member.
    #[cfg(feature = "multihop")]
    Neighbors(Allowed),
}

impl Answers {
    pub(crate) fn includes(&self, peer: &EndpointId) -> bool {
        match (self, peer) {
            (Self::Everyone, _) => true,
            #[cfg(feature = "multihop")]
            (Self::Neighbors(allowed), peer) => allowed.contains(peer),
        }
    }
}
