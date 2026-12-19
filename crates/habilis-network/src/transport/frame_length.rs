//! The length that opens a unicast frame on its stream: four bytes, big endian, then the frame.

/// The four bytes that name the length of a frame, or `None` when the length does not fit them.
pub(crate) fn encode(length: usize) -> Option<[u8; 4]> {
    u32::try_from(length).ok().map(u32::to_be_bytes)
}

/// The length that four bytes name. A length that this target cannot hold is `usize::MAX`, which no cap admits.
pub(crate) fn decode(prefix: [u8; 4]) -> usize {
    usize::try_from(u32::from_be_bytes(prefix)).unwrap_or(usize::MAX)
}
