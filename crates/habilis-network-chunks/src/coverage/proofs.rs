//! Kani proofs of the coverage bitmap.

use std::iter::Enumerate;
use std::slice;

use crate::{Coverage, coverage};

/// The most chunks a proof covers: two bytes of bitmap, the last one only partly used.
const MOST_CHUNKS: usize = 9;

/// After any inserts and removes, the bitmap agrees with a plain boolean model on every index,
/// counts and completeness follow, and the padding bits past the length stay clear.
#[kani::proof]
#[kani::unwind(12)]
fn the_bitmap_follows_a_boolean_model_and_keeps_its_padding_clear() {
    let len: usize = kani::any_where(|len: &usize| *len <= MOST_CHUNKS);
    let mut coverage = Coverage::empty(len);
    let mut model = [false; MOST_CHUNKS];

    for _ in 0..2 {
        let index: usize =
            kani::any_where(|index: &usize| *index <= MOST_CHUNKS || *index == usize::MAX);
        if kani::any() {
            coverage.insert(index);
            if index < len {
                model[index] = true;
            }
        } else {
            coverage.remove(index);
            if index < len {
                model[index] = false;
            }
        }
    }

    let mut held = 0usize;
    let indexed_model: Enumerate<slice::Iter<'_, bool>> = model.iter().enumerate();
    for (index, expected) in indexed_model {
        assert_eq!(
            coverage.contains(index),
            *expected && index < len,
            "contains follows the model, and nothing past the length is held"
        );
        held += usize::from(*expected && index < len);
    }
    assert!(
        !coverage.contains(usize::MAX),
        "an index past the end is never held"
    );
    assert_eq!(
        coverage.count(),
        held,
        "the count is the number of held chunks"
    );
    assert_eq!(
        coverage.is_complete(),
        held == len,
        "complete means every chunk is held, and an empty map is complete"
    );
    if let Some(last) = coverage.as_bits().last() {
        assert_eq!(
            *last & !(u8::MAX >> (coverage.as_bits().len() * 8 - len)),
            0,
            "the bits past the length stay clear"
        );
    }
    kani::cover!(held > 0 && held < len, "a partial coverage");
    kani::cover!(len > 0 && held == len, "a full coverage");
}

/// The complete coverage holds every index of its length and equals the empty coverage filled one by
/// one.
#[kani::proof]
#[kani::unwind(12)]
fn the_complete_coverage_holds_exactly_its_length() {
    let len: usize = kani::any_where(|len: &usize| *len <= MOST_CHUNKS);

    let complete = Coverage::complete(len);

    assert!(
        complete.is_complete(),
        "a coverage of every chunk reports itself complete"
    );
    assert_eq!(complete.count(), len, "complete holds every chunk");
    assert!(
        !complete.contains(len),
        "complete holds nothing past its length"
    );
    assert_eq!(complete.len(), len, "the length is kept");
    kani::cover!(len == 0, "an empty map is complete");
    kani::cover!(len == MOST_CHUNKS, "the largest map");
}

/// Decoding any bytes that are long enough gives the canonical bitmap: the one that a coverage holding
/// the same chunks has, so two equal coverages are equal under `Eq`. A bitmap that is too short is
/// refused, for any length.
#[kani::proof]
#[kani::unwind(12)]
fn a_decoded_bitmap_is_canonical_and_one_of_another_length_is_refused() {
    let len: usize = kani::any_where(|len: &usize| *len <= MOST_CHUNKS);
    let bytes: [u8; 2] = [kani::any(), kani::any()];
    let given: usize = kani::any_where(|given: &usize| *given <= 2);

    let decoded = coverage::canonical_bits(&bytes[..given], len);

    let needed = len.div_ceil(8);
    assert_eq!(
        decoded.is_some(),
        given == needed,
        "only a bitmap of exactly the needed bytes decodes"
    );
    if let Some(bits) = &decoded {
        let mut rebuilt = Coverage::empty(len);
        for index in 0..len {
            if bytes[index / 8] & (1 << (index % 8)) != 0 {
                rebuilt.insert(index);
            }
        }
        assert!(
            *bits == rebuilt.as_bits(),
            "the padding bits do not make a different bitmap"
        );
    }
    kani::cover!(given < needed, "a short bitmap");
    kani::cover!(given > needed, "a long bitmap");
    kani::cover!(
        len % 8 != 0 && given == needed && given > 0,
        "a padded last byte"
    );
}
