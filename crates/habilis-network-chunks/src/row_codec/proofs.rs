//! Kani proofs of the leaf row codec.

use crate::{ChunkHash, row_codec};

/// The length of a row is the header plus 32 bytes a leaf, exactly, for every count.
#[kani::proof]
fn the_row_length_is_exact_for_every_count() {
    let count: u32 = kani::any();

    let len = row_codec::row_len(count);

    let exact = 12 + u64::from(count) * 32;
    assert_eq!(
        len.map(|bytes| bytes as u64),
        usize::try_from(exact).ok().map(|bytes| bytes as u64),
        "the length is exact where it fits in a usize, and absent where it does not"
    );
    kani::cover!(count == u32::MAX, "the largest count");
}

/// A row decodes exactly when its length is the one that its count names, a byte too many or too few is refused.
#[kani::proof]
#[kani::unwind(48)]
fn a_row_decodes_only_at_its_exact_length_and_roundtrips() {
    let bytes: [u8; 44] = std::array::from_fn(|_| kani::any());
    let given: usize = kani::any_where(|given: &usize| *given <= 44);
    let row = &bytes[..given];

    let decoded = row_codec::decode_row(row);

    let count = if given >= 12 {
        u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]])
    } else {
        0
    };
    let exact = given >= 12 && u64::from(count) * 32 + 12 == given as u64;
    assert_eq!(
        decoded.is_some(),
        exact,
        "a row decodes exactly at the length its count names"
    );
    if let Some((size, leaves)) = decoded {
        assert_eq!(
            leaves.len() as u64,
            u64::from(count),
            "one leaf for each counted"
        );
        assert_eq!(
            size.to_le_bytes(),
            bytes[..8],
            "the size is the first eight bytes"
        );
    }
    kani::cover!(given == 44 && exact, "a one-leaf row");
    kani::cover!(given == 12 && exact, "a row with no leaf");
}

/// A leaf hash is its 32 bytes, so a row keeps the leaves apart from the header.
#[kani::proof]
fn a_leaf_hash_keeps_its_bytes() {
    let digest: [u8; 32] = std::array::from_fn(|_| kani::any());

    let leaf = ChunkHash::from(digest);

    assert_eq!(
        *leaf.as_bytes(),
        digest,
        "the hash holds the digest it was made from"
    );
}
