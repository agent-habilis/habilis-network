//! One address of an own interface, with its subnet.

use std::net::IpAddr;

/// An address that an interface of this computer holds, and the length of its prefix.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OwnNet {
    address: IpAddr,
    prefix_len: u8,
}

impl OwnNet {
    /// A browser names no address of its own, so nothing makes one there.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn new(address: IpAddr, prefix_len: u8) -> Self {
        Self {
            address: address.to_canonical(),
            prefix_len,
        }
    }

    /// Whether `remote` is the address of the interface itself.
    pub(super) fn is_address(&self, remote: IpAddr) -> bool {
        self.address == remote
    }

    /// Whether `remote` is in the subnet. A prefix of length 0 names none.
    pub(super) fn holds(&self, remote: IpAddr) -> bool {
        match (self.address, remote) {
            (IpAddr::V4(own), IpAddr::V4(remote)) => same_prefix(
                u128::from(own.to_bits()),
                u128::from(remote.to_bits()),
                self.prefix_len,
                32,
            ),
            (IpAddr::V6(own), IpAddr::V6(remote)) => {
                same_prefix(own.to_bits(), remote.to_bits(), self.prefix_len, 128)
            }
            (IpAddr::V4(_), IpAddr::V6(_)) | (IpAddr::V6(_), IpAddr::V4(_)) => false,
        }
    }
}

/// Whether the first `prefix_len` of `width` bits of `left` and `right` are the same.
fn same_prefix(left: u128, right: u128, prefix_len: u8, width: u32) -> bool {
    let prefix_len = u32::from(prefix_len).min(width);
    prefix_len != 0 && (left ^ right) >> (width - prefix_len) == 0
}
