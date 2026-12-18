//! The byte form of a leaf row, shared by every store that persists one.
//!
//! `size(u64 LE) ‖ count(u32 LE) ‖ leaves(32 × count)`, and exactly that many bytes.

use crate::{ChunkError, ChunkHash, ChunkMap};

/// The bytes before the first leaf: the size and the count.
const HEADER_BYTES: usize = 12;
/// The bytes of one leaf.
const LEAF_BYTES: usize = 32;

/// Serialize a map as one row.
pub(crate) fn encode_map(map: &ChunkMap) -> Vec<u8> {
    encode_row(map.size(), map.leaves())
}

/// Serialize a size and its leaves as one row.
pub(crate) fn encode_row(size: u64, leaves: &[ChunkHash]) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(HEADER_BYTES.saturating_add(leaves.len().saturating_mul(LEAF_BYTES)));
    out.extend_from_slice(&size.to_le_bytes());
    out.extend_from_slice(
        &u32::try_from(leaves.len())
            .unwrap_or(u32::MAX)
            .to_le_bytes(),
    );
    for leaf in leaves {
        out.extend_from_slice(leaf.as_bytes());
    }
    out
}

/// Read a stored row back into a map.
///
/// `build_tree` recomputes the root, so a row corrupted in storage names a different file rather
/// than impersonating this one.
pub(crate) fn decode_map(bytes: &[u8]) -> Result<ChunkMap, ChunkError> {
    let Some((size, leaves)) = decode_row(bytes) else {
        return Err(ChunkError::Malformed(format!(
            "a stored chunk map is {HEADER_BYTES} bytes and 32 for each leaf its count names, got {}",
            bytes.len()
        )));
    };
    ChunkMap::build_tree(leaves, size)
}

/// The size and the leaves of a row, or `None` when `bytes` is not exactly one row.
pub(crate) fn decode_row(bytes: &[u8]) -> Option<(u64, Vec<ChunkHash>)> {
    let header = bytes.get(..HEADER_BYTES)?;
    let size = u64::from_le_bytes(header[..8].try_into().ok()?);
    let count = u32::from_le_bytes(header[8..].try_into().ok()?);
    let leaf_bytes = bytes.get(HEADER_BYTES..)?;
    if row_len(count)? != bytes.len() {
        return None;
    }
    let (digests, _): (&[[u8; LEAF_BYTES]], &[u8]) = leaf_bytes.as_chunks();
    let leaves = digests
        .iter()
        .map(|digest| ChunkHash::from(*digest))
        .collect();
    Some((size, leaves))
}

/// The bytes of a row that names `count` leaves, or `None` when that does not fit in a `usize`.
pub(crate) fn row_len(count: u32) -> Option<usize> {
    // A `u64` holds the largest row (`u32::MAX` leaves), so only the narrowing to `usize` can fail.
    usize::try_from(HEADER_BYTES as u64 + u64::from(count) * LEAF_BYTES as u64).ok()
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{decode_map, encode_map, row_len};
    use crate::ChunkMap;

    #[test]
    fn a_map_survives_its_row() {
        let _guard = ::habilis_network_test_tracing::init();
        let map = ChunkMap::build(&vec![5u8; crate::CHUNK_BYTES_USIZE + 3]);

        let back = decode_map(&encode_map(&map)).expect("the row of a map decodes");

        assert_eq!(back, map, "the map is the one that was stored");
    }

    #[test]
    fn a_row_with_trailing_bytes_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut row = encode_map(&ChunkMap::build(b"a file"));
        row.push(0);

        assert!(
            decode_map(&row).is_err(),
            "a row longer than its count says is corrupt, not a row with a tail"
        );
    }

    #[test]
    fn a_row_that_is_too_short_for_its_count_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut row = encode_map(&ChunkMap::build(b"a file"));
        row.pop();

        assert!(decode_map(&row).is_err(), "a cut row is refused");
        assert!(
            decode_map(&row[..5]).is_err(),
            "a row without a header is refused"
        );
    }

    #[test]
    fn the_largest_count_is_a_length_not_an_overflow() {
        let _guard = ::habilis_network_test_tracing::init();

        assert_eq!(
            row_len(u32::MAX),
            usize::try_from(u64::from(u32::MAX) * 32 + 12).ok(),
            "the row length is exact where it fits and absent where it does not"
        );
    }
}

/// The leaf row as a fuzz target: what a store reads back from disk or from a browser, for any bytes.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod fuzz {
    use std::iter;

    use super::{decode_map, decode_row, encode_map, encode_row};

    /// The property of a row, for any bytes.
    ///
    /// - A row decodes only at the exact length that its count names, and a row that decodes encodes back to the same bytes (one row, one text).
    /// - A map that decodes (the root is recomputed from the leaves, so a row cannot name a root of its own) encodes back to the same bytes.
    fn check_row(bytes: &[u8]) {
        if let Some((size, leaves)) = decode_row(bytes) {
            assert_eq!(
                encode_row(size, &leaves),
                bytes,
                "a row that decodes is the row of its size and leaves"
            );
        }
        if let Ok(map) = decode_map(bytes) {
            assert_eq!(
                encode_map(&map),
                bytes,
                "a map that decodes is the map of its row"
            );
            assert_eq!(map.leaves().len(), map.len(), "the leaves are the length");
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn row_holds_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_row(bytes));
    }

    /// Rows of none, one and two leaves, and rows that are one byte short or long, as the first inputs of the target.
    #[test]
    fn row_holds_for_rows_of_a_few_leaves() {
        for leaves in 0..3_u8 {
            let mut row = vec![0; 8];
            row.extend_from_slice(&u32::from(leaves).to_le_bytes());
            row.extend(iter::repeat_n(7_u8, usize::from(leaves) * 32));
            check_row(&row);
            row.push(0);
            check_row(&row);
            row.pop();
            row.pop();
            check_row(&row);
        }
    }
}
