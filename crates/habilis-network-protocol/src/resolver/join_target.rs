//! What a join accepts: a bare mesh id.

use std::str::FromStr;

use super::join_target_error::JoinTargetError;
use crate::MeshId;
use crate::meshes::MeshIdError;

/// What a join accepts: a bare base58 mesh id. A shared *string* is not a
/// join target — it derives its own mesh through the topic path. Classified
/// and validated **once**, at the boundary (clap `FromStr` / MCP entry), so
/// `resolve` matches the variant instead of re-sniffing a `String`.
///
/// # Examples
///
/// Text that is not a mesh id does not parse.
///
/// ```
/// use habilis_network_protocol::JoinTarget;
///
/// let target: Result<JoinTarget, _> = "not a mesh id".parse();
/// assert!(target.is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinTarget {
    /// A bare base58 mesh id — resolves with no I/O.
    Mesh(MeshId),
}

impl FromStr for JoinTarget {
    type Err = JoinTargetError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let trimmed = input.trim();
        let parsed: Result<MeshId, MeshIdError> = trimmed.parse();
        match parsed {
            Ok(id) => Ok(JoinTarget::Mesh(id)),
            // Wrong length or wrong charset means it was never a token; a
            // payload that decodes far enough to fail on its *contents* is a
            // real id the user mistyped, and keeps its specific reason.
            Err(MeshIdError::Length(_) | MeshIdError::Charset(_)) => {
                Err(JoinTargetError::Unrecognized(trimmed.to_owned()))
            }
            Err(other) => Err(JoinTargetError::MalformedMeshId(other)),
        }
    }
}
