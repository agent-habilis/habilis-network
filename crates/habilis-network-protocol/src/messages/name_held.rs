use habilis_network_util::js_number::JsUint;
use iroh_base::PublicKey;
use serde::{Deserialize, Serialize};

/// The body of a [`MessageKind::ProofRequest`](super::MessageKind::ProofRequest) to a session that claims a
/// nickname that a member holds. The named member answers with its proof and is admitted. Any other member
/// learns from it that the sender does not accept its frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct NameHeld {
    /// The identity of the member that holds the nickname.
    pub by: PublicKey,
    /// How long the holder has been silent, when the sender knows that it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silent_secs: Option<JsUint>,
}

impl NameHeld {
    /// The body that names `by` as the holder, silent for `silent_secs` when the sender knows that it is.
    #[must_use]
    pub fn new(by: PublicKey, silent_secs: Option<JsUint>) -> Self {
        Self { by, silent_secs }
    }
}
