use iroh_base::EndpointId;
use serde::{Deserialize, Serialize};

use crate::signal_error::SignalError;

/// Envelope wire version, carried in every message so a future incompatible
/// change can be detected without a new ALPN/route.
pub const SIGNAL_VERSION: u32 = 1;

/// Cap on a serialized envelope (an SDP is a few kilobytes; this bounds hostile
/// input on the HTTP signaling path and the iroh stream framing alike).
pub const MAX_ENVELOPE_BYTES: usize = 64 * 1024;

/// One JSEP signal message (vanilla ICE: candidates ride inside the SDP,
/// there is no trickle message).
///
/// `endpoint_id` lets the receiving transport key the session. Over an
/// authenticated carrier (an iroh bidi stream) the receiver MUST ignore it
/// and use the TLS-proven remote id instead; over an unauthenticated one
/// (the browser HTTP endpoint) it is a claim — the QUIC handshake above the
/// data channel authenticates the real identity, so a false claim only
/// breaks the liar's own session.
///
/// # Examples
///
/// An offer envelope names the endpoint that sent it.
///
/// ```
/// use habilis_network_iroh_webrtc_transport::SignalEnvelope;
/// use iroh_base::SecretKey;
///
/// let id = SecretKey::from_bytes(&[1u8; 32]).public();
/// let envelope = SignalEnvelope::offer(id, "v=0");
/// assert_eq!(envelope.claimed_endpoint().expect("the endpoint parses"), id);
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
#[non_exhaustive]
pub enum SignalEnvelope {
    /// A session offer, with the SDP of the caller.
    Offer {
        /// The protocol version of the envelope.
        #[serde(rename = "v")]
        version: u32,
        /// The endpoint id of the sender, in hex.
        endpoint_id: String,
        /// The session description.
        sdp: String,
    },
    /// A session answer, with the SDP of the callee.
    Answer {
        /// The protocol version of the envelope.
        #[serde(rename = "v")]
        version: u32,
        /// The endpoint id of the sender, in hex.
        endpoint_id: String,
        /// The session description.
        sdp: String,
    },
    /// A failure to set the session up, with the reason.
    Error {
        /// The protocol version of the envelope.
        #[serde(rename = "v")]
        version: u32,
        /// Why the session failed.
        reason: String,
    },
}

impl SignalEnvelope {
    /// An offer carrying `sdp`, stamped with the current [`SIGNAL_VERSION`].
    #[must_use]
    pub fn offer(local: EndpointId, sdp: &str) -> Self {
        Self::Offer {
            version: SIGNAL_VERSION,
            endpoint_id: local.to_string(),
            sdp: sdp.to_owned(),
        }
    }

    /// The reply to an [`offer`](Self::offer), same shape.
    #[must_use]
    pub fn answer(local: EndpointId, sdp: &str) -> Self {
        Self::Answer {
            version: SIGNAL_VERSION,
            endpoint_id: local.to_string(),
            sdp: sdp.to_owned(),
        }
    }

    /// An error envelope with the given reason.
    #[must_use]
    pub fn error(reason: &str) -> Self {
        Self::Error {
            version: SIGNAL_VERSION,
            reason: reason.to_owned(),
        }
    }

    /// The endpoint id the remote side claims in this envelope.
    ///
    /// # Errors
    /// # Errors
    /// [`SignalError::Remote`] for an error envelope, or [`SignalError::EndpointId`]
    /// for an endpoint id that does not parse.
    pub fn claimed_endpoint(&self) -> Result<EndpointId, SignalError> {
        match self {
            Self::Offer { endpoint_id, .. } | Self::Answer { endpoint_id, .. } => endpoint_id
                .parse()
                .map_err(|error| SignalError::EndpointId(Box::new(error))),
            Self::Error { reason, .. } => Err(SignalError::Remote {
                reason: reason.clone(),
            }),
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod fuzz {
    use std::fs;
    use std::path::Path;

    use iroh_base::EndpointId;

    use super::SignalEnvelope;

    /// What the reader of a signal envelope must hold for any bytes: a text that parses is judged without a panic, the endpoint that it claims
    /// (the sender writes it, so it is any text) parses or is refused and never panics, an endpoint that parses prints back to a text that
    /// parses to the same endpoint, and the envelope writes and reads back to the same text.
    fn check_signal_envelope(bytes: &[u8]) {
        let read: Result<SignalEnvelope, serde_json::Error> = serde_json::from_slice(bytes);
        let Ok(envelope) = read else {
            return;
        };
        if let Ok(endpoint) = envelope.claimed_endpoint() {
            let printed: Result<EndpointId, _> = endpoint.to_string().parse();
            assert_eq!(
                printed.ok(),
                Some(endpoint),
                "a claimed endpoint prints back to itself"
            );
        }
        let written =
            serde_json::to_string(&envelope).expect("an envelope that was read serializes");
        let again: SignalEnvelope =
            serde_json::from_str(&written).expect("an envelope that was written reads back");
        assert_eq!(
            serde_json::to_string(&again).expect("an envelope serializes"),
            written,
            "the text of an envelope is a fixed point"
        );
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn signal_envelope_holds_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_signal_envelope(bytes));
    }

    /// The golden vectors are the seeds: every envelope fixture goes through the property, whole and cut at each byte.
    #[test]
    fn signal_envelope_holds_for_the_golden_vectors() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors");
        let mut seen = 0;
        for entry in fs::read_dir(dir).expect("the fixtures are there") {
            let path = entry.expect("an entry").path();
            let name: &str = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            if !name.starts_with("signal-envelope-") {
                continue;
            }
            let text = fs::read(&path).expect("a fixture reads");
            check_signal_envelope(&text);
            for end in 0..text.len() {
                check_signal_envelope(&text[..end]);
            }
            seen += 1;
        }
        assert_eq!(seen, 3, "the three envelope fixtures were found");
    }
}
