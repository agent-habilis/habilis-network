//! The mesh's derivation secret: the wire seed or a password key.

use std::fmt;

use crate::crypto::SymmetricKey;

/// The mesh's derivation secret.
///
/// An enum rather than an `Option` field so a future third alternative has
/// nowhere ambiguous to live.
#[derive(Clone)]
pub(super) enum MeshSecret {
    /// No password applied: derivations use the wire seed.
    Open,
    /// The Argon2id-stretched password key. Every derivation (topic,
    /// rendezvous, port ladder) switches onto it, so holding the id without
    /// the password computes nothing reachable.
    Password(SymmetricKey),
}

impl fmt::Debug for MeshSecret {
    // Redact every variant's payload: the stretched key is the password.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open => formatter.write_str("Open"),
            Self::Password(_) => formatter.write_str("Password(***)"),
        }
    }
}
