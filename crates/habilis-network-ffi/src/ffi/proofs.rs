//! Kani proofs of the C boundary: what is written into a caller's buffer, and what is accepted as one.

use std::ffi::c_char;
use std::{array, str};

use crate::ffi;

/// The byte that a `c_char` holds, whatever the signedness of `c_char` on the platform.
fn byte_of(character: c_char) -> u8 {
    u8::from_ne_bytes(character.to_ne_bytes())
}

/// The largest allocation, and so the longest buffer that is a slice.
const LARGEST_ALLOCATION: usize = isize::MAX.unsigned_abs();

/// `copy_out` writes the text and its NUL when they fit and nothing otherwise, never past `cap`, and
/// returns the length that the text needs, for a NULL buffer and any capacity.
#[kani::proof]
#[kani::unwind(8)]
fn copy_out_fits_the_text_and_its_nul_or_writes_nothing() {
    let bytes: [u8; 3] = array::from_fn(|_| kani::any_where(|byte: &u8| *byte < 0x80));
    let length: usize = kani::any_where(|length: &usize| *length <= 3);
    let Ok(text) = str::from_utf8(&bytes[..length]) else {
        panic!("ASCII is text");
    };
    let before: [c_char; 5] = array::from_fn(|_| kani::any());
    let mut buffer = before;
    let cap: usize = kani::any_where(|cap: &usize| *cap <= 5);
    let null: bool = kani::any();
    let pointer: *mut c_char = if null {
        std::ptr::null_mut()
    } else {
        buffer.as_mut_ptr()
    };

    // SAFETY: the buffer is NULL, or writable for `cap <= 5` bytes.
    let needed = unsafe { ffi::copy_out(text, pointer, cap) };

    assert_eq!(
        usize::try_from(needed).ok(),
        Some(length),
        "the return is the length that the text needs"
    );
    if !null && length < cap {
        for slot in 0..length {
            assert_eq!(byte_of(buffer[slot]), bytes[slot], "the text is written");
        }
        assert_eq!(buffer[length], 0, "the text is NUL-terminated");
        for slot in length + 1..5 {
            assert_eq!(
                buffer[slot], before[slot],
                "nothing past the NUL is touched"
            );
        }
    } else {
        assert_eq!(
            buffer, before,
            "a text that does not fit, or a NULL buffer, writes nothing"
        );
    }
    kani::cover!(!null && length < cap, "the text fits");
    kani::cover!(!null && length >= cap, "the text does not fit");
    kani::cover!(null, "a NULL buffer");
}

/// The nicknames that the proof tries: every width of character, and some that do not fit.
const NICKNAMES: [&str; 8] = ["", "a", "é", "世", "😀", "aé", "世😀", "ééé"];

/// A nickname field holds the longest prefix of whole characters that leaves room for the NUL: a NUL
/// within the field, text that is valid and a prefix of the nickname, and no character cut in two.
#[kani::proof]
#[kani::unwind(8)]
fn a_nickname_field_holds_whole_characters_and_a_nul() {
    const CAP: usize = 6;
    let pick: usize = kani::any_where(|pick: &usize| *pick < NICKNAMES.len());
    let nick = NICKNAMES[pick];
    let mut field: [c_char; CAP] = array::from_fn(|_| kani::any());

    ffi::write_nick(&mut field, nick);

    let Some(length) = field.iter().position(|byte| *byte == 0) else {
        panic!("the field is NUL-terminated within its bounds");
    };
    assert!(length < CAP, "the text leaves room for the NUL");
    assert!(nick.is_char_boundary(length), "no character is cut in two");
    let nick_bytes = nick.as_bytes();
    for slot in 0..length {
        assert_eq!(
            byte_of(field[slot]),
            nick_bytes[slot],
            "the field holds a prefix of the nickname"
        );
    }
    // The longest boundary that fits, found by trying every length.
    let mut longest = 0;
    for end in 0..CAP {
        if end <= nick.len() && nick.is_char_boundary(end) {
            longest = end;
        }
    }
    assert_eq!(length, longest, "no whole character that fits is dropped");
    kani::cover!(nick.len() >= CAP, "a nickname that does not fit");
    kani::cover!(
        nick.len() >= CAP && length < CAP - 1,
        "a cut that stops short of the last byte"
    );
    kani::cover!(nick.len() < CAP, "a nickname that fits");
}

/// A key field holds the 64 hex digits and a NUL, whatever the digits are.
#[kani::proof]
#[kani::unwind(70)]
fn a_key_field_holds_the_digits_and_a_nul() {
    let hex: [u8; 64] = array::from_fn(|_| kani::any());
    let mut field: [c_char; ffi::KEY_CAP] = [1; ffi::KEY_CAP];

    ffi::write_key(&mut field, &hex);

    assert_eq!(field[64], 0, "the key is NUL-terminated");
    for slot in 0..hex.len() {
        assert_eq!(
            byte_of(field[slot]),
            hex[slot],
            "a digit is where it was put"
        );
    }
    kani::cover!(hex[0] != hex[1], "a key whose digits differ");
}

/// A buffer is accepted as a slice exactly when it is not NULL with bytes in it and its length is no
/// more than `isize::MAX`.
#[kani::proof]
fn a_buffer_is_a_slice_only_when_it_is_not_null_and_not_past_the_largest_allocation() {
    let len: usize = kani::any();
    let null: bool = kani::any();
    let mut byte = 0u8;
    let pointer: *const u8 = if null {
        std::ptr::null()
    } else {
        &raw mut byte
    };

    let refused = ffi::caller_slice_error(pointer, len);

    assert_eq!(
        refused.is_none(),
        !(len > 0 && null) && len <= LARGEST_ALLOCATION,
        "refused exactly when NULL with bytes, or longer than an allocation can be"
    );
    kani::cover!(refused.is_none() && len > 0, "a usable buffer");
    kani::cover!(null && len > 0, "a NULL buffer with bytes");
    kani::cover!(
        !null && len > LARGEST_ALLOCATION,
        "a length past isize::MAX"
    );
}
