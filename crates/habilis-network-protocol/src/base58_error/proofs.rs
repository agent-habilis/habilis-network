//! Kani proofs of the cursor reader of the base58check wire vocabulary.

use crate::base58_error;

/// `take_array` never panics, and it moves the cursor exactly when it returns bytes: by the
/// width read, and never past the end of the input.
#[kani::proof]
#[kani::unwind(6)]
fn take_array_moves_the_cursor_only_by_the_bytes_it_returns() {
    let bytes: [u8; 4] = kani::any();
    let length: usize = kani::any();
    kani::assume(length <= bytes.len());
    let start: usize = kani::any();
    let mut position = start;

    let taken: Option<[u8; 3]> = base58_error::take_array(&bytes[..length], &mut position);

    if let Some(array) = taken {
        assert_eq!(
            position,
            start + 3,
            "a successful read advances the cursor by the width"
        );
        assert!(
            position <= length,
            "a successful read never ends past the input"
        );
        assert_eq!(
            array,
            [bytes[start], bytes[start + 1], bytes[start + 2]],
            "the bytes returned are the ones at the cursor"
        );
        kani::cover!(start == 0, "a read from the start succeeds");
        kani::cover!(start == 1, "a read from the middle succeeds");
    } else {
        assert_eq!(
            position, start,
            "a short read leaves the cursor where it was"
        );
        kani::cover!(start > length, "a cursor past the end fails");
        kani::cover!(
            start <= length,
            "a cursor inside the input can still be short"
        );
    }
}

/// A cursor at `usize::MAX` neither overflows nor reads.
#[kani::proof]
fn take_array_on_a_huge_cursor_is_none() {
    let bytes: [u8; 4] = kani::any();
    let mut position = usize::MAX - kani::any_where(|gap: &usize| *gap < 3);
    let before = position;

    let taken: Option<[u8; 3]> = base58_error::take_array(&bytes, &mut position);

    assert!(taken.is_none(), "no input is that long");
    assert_eq!(position, before, "a failed read keeps the cursor");
    kani::cover!(taken.is_none(), "a read at a huge cursor fails");
}
