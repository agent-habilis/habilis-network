//! The wire version of the message envelope.

/// Protocol version embedded in every message, `18.0`. `parse` reads only this exact version: it
/// refuses a frame of any other version, and the error names that version, also when the frame
/// fails on a field too.
///
/// The crypto byte-domains are mixed into signature and key-derivation transcripts, so a change of a
/// domain changes the bytes that a peer derives, and its signature verification fails *silently*.
/// The exact-match gate in `parse` turns that into a loud rejection rather than a frame that folds
/// to a no-op and diverges. Change a domain or the envelope, bump this.
///
/// The domains carry the **engine's** name (`habilis-mesh/…`): the unicast and blob ALPNs, the
/// seal/sym/x25519/invite seeds, the message signing domain, the directory base seed, and the
/// shared-document genesis actor. A consumer's own bridge ALPN carries the name of the application,
/// because it belongs to the application, not to this engine.
///
/// The identity wire key is **`mesh`**, and so is the internal vocabulary. The user-facing noun for
/// a session is **gossip**, but that is a CLI/docs/MCP surface word and never reaches the wire.
pub(crate) const VERSION: &str = "18.0";
