//! The random 32-byte seed of a mesh id.

use super::SymmetricKey;

use super::derive;

use std::fmt;
/// The random 32 bytes that a mesh id carries, and the salts of the key
/// derivations. Whoever holds it can join an open mesh, so `Debug` prints no
/// byte; unlike [`SymmetricKey`] it is `Copy` and comparable, because it is
/// public material of the id and not a key. It is not wiped on drop: the id
/// carries these bytes in plain text, so a wipe would protect nothing.
///
/// # Examples
///
/// A seed holds 32 bytes, and each label derives its own key from it.
///
/// ```
/// use habilis_network_protocol::Seed;
///
/// let seed = Seed::new([3u8; 32]);
/// assert_eq!(seed.as_bytes(), &[3u8; 32]);
///
/// let key = seed.derive(b"state");
/// assert_ne!(key.as_bytes(), seed.as_bytes());
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Seed([u8; 32]);

impl Seed {
    /// Wrap 32 raw bytes.
    #[must_use]
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The raw bytes, borrowed.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Derive an independent [`SymmetricKey`] for `label`: the hash of the
    /// seed under a domain and the label, held in a wiped buffer.
    ///
    /// # Panics
    /// If `label` exceeds 255 bytes; labels are short internal constants.
    #[must_use]
    pub fn derive(&self, label: &[u8]) -> SymmetricKey {
        SymmetricKey::from(derive::derive_secret(&self.0, label))
    }
}

impl fmt::Debug for Seed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Seed(***)")
    }
}
