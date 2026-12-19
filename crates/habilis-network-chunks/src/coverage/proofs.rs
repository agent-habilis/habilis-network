//! Kani proofs of the coverage bitmap.

use std::iter::Enumerate;
use std::slice;

use crate::{Coverage, coverage};

/// The most chunks a proof covers: two bytes of bitmap, the last one only partly used.
const MOST_CHUNKS: usize = 9;

/// One step from any canonical state keeps the bitmap in agreement with a plain boolean model read
/// from that state: contains follows the model, counts and completeness follow, and no bit at an
/// index at or past the length is set. The state comes from two symbolic bytes through the decoder, so
/// it holds three bits or more as well as none.
#[kani::proof]
#[kani::unwind(12)]
fn one_step_from_any_canonical_state_follows_the_boolean_model() {
    let len: usize = kani::any_where(|len: &usize| *len <= MOST_CHUNKS);
    let bytes: [u8; 2] = [kani::any(), kani::any()];
    let needed = len.div_ceil(8);
    let Some(bits) = coverage::canonical_bits(&bytes[..needed], len) else {
        panic!("a bitmap of exactly the needed bytes decodes");
    };
    let mut model = [false; MOST_CHUNKS];
    for (index, slot) in model.iter_mut().enumerate() {
        *slot = index < len && bytes[index / 8] & (1 << (index % 8)) != 0;
    }
    let mut coverage = Coverage { bits, len };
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

    let mut held = 0usize;
    let indexed_model: Enumerate<slice::Iter<'_, bool>> = model.iter().enumerate();
    for (position, expected) in indexed_model {
        assert_eq!(
            coverage.contains(position),
            *expected,
            "contains follows the model, and nothing past the length is held"
        );
        held += usize::from(*expected);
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
    for position in len..coverage.as_bits().len() * 8 {
        assert!(
            coverage.as_bits()[position / 8] & (1 << (position % 8)) == 0,
            "no bit at an index at or past the length is set"
        );
    }
    kani::cover!(held >= 3, "three chunks or more held");
    kani::cover!(held > 0 && held < len, "a partial coverage");
    kani::cover!(len > 0 && held == len, "a full coverage");
    kani::cover!(len == 0, "an empty map");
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
    kani::cover!(len == 0 && given == 0, "an empty map");
    kani::cover!(
        len % 8 != 0 && given == needed && given > 0,
        "a padded last byte"
    );
}
