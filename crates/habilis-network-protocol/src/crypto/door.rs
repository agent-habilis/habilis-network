//! The doors of a mesh: 1 endpoint identity for each relay of its list.

use super::Keying;
use iroh_base::{RelayUrl, SecretKey};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::derive;

/// The secret key of the door on `relay`. Each relay has its own, so that an endpoint id names
/// one path. It follows the seed of the mesh, so that only a holder of the seed can compute it.
#[must_use]
pub(crate) fn door_secret(source: Keying<'_>, relay: &RelayUrl) -> SecretKey {
    let mut hasher = Sha256::new();
    hasher.update(derive::derive_secret(source.bytes(), b"door"));
    hasher.update(canonical_relay(relay));
    let mut bytes = Zeroizing::new([0u8; 32]);
    bytes.copy_from_slice(&hasher.finalize());
    SecretKey::from_bytes(&bytes)
}

/// The text of `relay` that both sides hash: scheme, host with no final dot, port written out,
/// path, and the query if there is one (a custom relay can carry a token there). The parse of a URL already lowers the case of the scheme and of the host.
fn canonical_relay(relay: &RelayUrl) -> String {
    let host = relay.host_str().unwrap_or_default().trim_end_matches('.');
    let port = relay.port_or_known_default().unwrap_or_default();
    let query = relay
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    // iroh 1.7 adds a slash to a path that ends without one, and iroh 1.0.3 does not. A peer on
    // either version has to hash the same text, so the slash after a path is no part of it.
    let path = relay.path();
    let path: &str = path
        .strip_suffix('/')
        .filter(|rest| !rest.is_empty())
        .unwrap_or(path);
    format!("{}://{host}:{port}{path}{query}", relay.scheme())
}
