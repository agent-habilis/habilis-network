//! Kani proofs of the leaf row codec.

use std::array;

use crate::{ChunkHash, row_codec};

/// A row decodes exactly when its length is the one that its count names, for any header. The leaf
/// bytes are fixed, so the proof reads the header rules without a symbolic leaf.
#[kani::proof]
#[kani::unwind(46)]
fn a_row_decodes_only_at_its_exact_length() {
    let bytes: [u8; 44] = array::from_fn(|index| {
        if index < 12 {
            kani::any()
        } else {
            u8::try_from(index).unwrap_or(0)
        }
    });
    let header = &bytes[..12];
    let given: usize = kani::any_where(|given: &usize| *given <= 44);
    let row = &bytes[..given];

    let decoded = row_codec::decode_row(row);

    let count = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    let counted = usize::try_from(count).unwrap_or(usize::MAX);
    let exact = given >= 12
        && counted
            .checked_mul(32)
            .and_then(|leaf_bytes| leaf_bytes.checked_add(12))
            == Some(given);
    assert_eq!(
        decoded.is_some(),
        exact,
        "a row decodes exactly at the length its count names"
    );
    if let Some((size, leaves)) = decoded {
        assert_eq!(
            u64::try_from(leaves.len()),
            Ok(u64::from(count)),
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

/// A row of two leaves gives back both, each in its place: a decoder that reads every leaf from the first offset gives the
/// first leaf twice. The leaves are two digests that differ in one symbolic byte each, so the whole of each is read.
#[kani::proof]
#[kani::unwind(78)]
fn a_two_leaf_row_gives_back_both_leaves_in_order() {
    let size: u64 = kani::any();
    let first_byte: u8 = kani::any();
    let second_byte: u8 = kani::any();
    kani::assume(first_byte != second_byte);
    let mut first = [7_u8; 32];
    let mut second = [9_u8; 32];
    first[31] = first_byte;
    second[31] = second_byte;
    let leaves = [ChunkHash::from(first), ChunkHash::from(second)];

    let row = row_codec::encode_row(size, &leaves);
    let decoded = row_codec::decode_row(&row);

    let Some((back_size, back)) = decoded else {
        panic!("a row that was just encoded decodes");
    };
    assert_eq!(row.len(), 76, "a two-leaf row is 76 bytes");
    assert_eq!(back_size, size, "the size comes back");
    assert_eq!(back.len(), 2, "two leaves come back");
    assert!(back[0] == leaves[0], "the first leaf comes back first");
    assert!(back[1] == leaves[1], "the second leaf comes back second");
    kani::cover!(size > 0, "a file with bytes");
}
