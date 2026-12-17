//! Kani proofs of the check of a map answer, for every size that a pointer can name.

use crate::chunk_fetch::{FetchError, answer_check};

/// The check of a map answer never panics or overflows, whatever size the pointer names (the whole
/// range of a `u64`) and whatever bytes the answer holds. An answer that passes declares that size,
/// and holds one 32 byte hash for each chunk of it, no more and no fewer.
#[kani::proof]
#[kani::unwind(14)]
fn a_map_answer_is_checked_against_any_size_without_overflow() {
    let expected: u64 = kani::any();
    let size: [u8; 8] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    let leaf: u8 = kani::any();
    let hashes: usize = kani::any_where(|count: &usize| *count <= 2);
    let mut answer = vec![answer_check_tag()];
    answer.extend_from_slice(&size);
    answer.extend_from_slice(&[leaf; 64][..32 * hashes]);

    let checked = answer_check::map_leaves(&answer, expected);

    if let Ok(leaves) = checked {
        assert_eq!(
            u64::from_le_bytes(size),
            expected,
            "an answer that passes declares the size"
        );
        assert_eq!(
            leaves.len(),
            32 * hashes,
            "the leaves are the bytes after the size"
        );
        assert_eq!(
            leaves.len(),
            answer_check::chunk_count(expected) * 32,
            "one hash for each chunk, no more and no fewer"
        );
    }
    if u64::from_le_bytes(size) != expected {
        assert!(
            matches!(checked, Err(FetchError::SizeMismatch { .. })),
            "another size is refused as a mismatch"
        );
    }
    kani::cover!(checked.is_ok(), "a map answer that passes is reachable");
    kani::cover!(
        matches!(checked, Err(FetchError::Malformed(_))),
        "a malformed map answer is reachable"
    );
}

/// The tag of a map answer.
fn answer_check_tag() -> u8 {
    crate::chunk_fetch::chunk_answer::TAG_MAP
}
