//! The prefix length of an `IPv4` network. A browser has no network interface to list, so it is not built there.
#![cfg(not(target_arch = "wasm32"))]

/// The prefix length of an `IPv4` network: 0 to 32 bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Prefix(u8);

impl Prefix {
    /// The prefix of `bits` bits, or `None` past 32: no `IPv4` address has more.
    pub(super) fn try_new(bits: u8) -> Option<Self> {
        (bits <= 32).then_some(Self(bits))
    }

    /// The number of bits of the network part.
    #[must_use]
    pub(super) fn bits(self) -> u8 {
        self.0
    }

    /// The mask of the network part: the top `bits` bits set.
    #[must_use]
    pub(super) fn mask(self) -> u32 {
        u32::MAX.checked_shl(32 - u32::from(self.0)).unwrap_or(0)
    }
}
