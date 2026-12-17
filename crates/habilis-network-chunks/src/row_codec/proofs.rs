//! Kani proofs of the leaf row codec.

use std::array;

use crate::{ChunkHash, row_codec};

/// A row decodes exactly when its length is the one that its count names, for any header. The leaf
/// bytes are fixed, so the proof reads the header rules without a symbolic leaf.
#[kani::proof]
#[kani::unwind(46)]
fn a_row_decodes_only_at_its_exact_length() {
    let bytes: [u8; 44] =
        array::from_fn(|index| if index < 12 { kani::any() } else { index as u8 });
    let header = &bytes[..12];
    let given: usize = kani::any_where(|given: &usize| *given <= 44);
    let row = &bytes[..given];

    let decoded = row_codec::decode_row(row);

    let count = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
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
            header[..8],
            "the size is the first eight bytes"
        );
    }
    kani::cover!(given == 44 && exact, "a one-leaf row");
    kani::cover!(given == 12 && exact, "a row with no leaf");
    kani::cover!(given > 12 && !exact, "a row with a wrong length");
}

/// A row of one leaf decodes to the size and the leaf that it was encoded from, for any size and any
/// leaf bytes.
#[kani::proof]
#[kani::unwind(46)]
fn a_one_leaf_row_gives_back_its_size_and_its_leaf() {
    let size: u64 = kani::any();
    let digest: [u8; 32] = array::from_fn(|_| kani::any());
    let leaf = ChunkHash::from(digest);

    let row = row_codec::encode_row(size, &[leaf]);
    let decoded = row_codec::decode_row(&row);

    let Some((back_size, leaves)) = decoded else {
        panic!("a row that was just encoded decodes");
    };
    assert_eq!(row.len(), 44, "a one-leaf row is 44 bytes");
    assert_eq!(back_size, size, "the size comes back");
    assert_eq!(leaves.len(), 1, "one leaf comes back");
    assert!(leaves[0] == leaf, "the leaf comes back");
    kani::cover!(size == 0, "an empty file");
    kani::cover!(size > 0, "a file with bytes");
}
