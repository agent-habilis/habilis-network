use std::iter;
use std::ops::RangeInclusive;

use arbitrary::{Error, Result, Unstructured};

/// A collection whose count of items is in `length`. Each count of the range can occur. When the
/// size of the range is no power of 2, the counts in the low part of the range come more often.
///
/// # Errors
/// The first error of `item`.
///
/// # Panics
/// If `length` is empty.
pub fn collection<T, I: FromIterator<T>>(
    input: &mut Unstructured<'_>,
    length: RangeInclusive<usize>,
    mut item: impl FnMut(&mut Unstructured<'_>) -> Result<T>,
) -> Result<I> {
    let count = input.int_in_range(length)?;
    iter::repeat_with(|| item(input)).take(count).collect()
}

/// Bytes of any value, with a count in `length`.
///
/// # Errors
/// The error of the input.
///
/// # Panics
/// If `length` is empty.
pub fn bytes(input: &mut Unstructured<'_>, length: RangeInclusive<usize>) -> Result<Vec<u8>> {
    collection(input, length, |input| {
        let byte = input.arbitrary()?;
        Ok(byte)
    })
}

/// `valid` after 1 to 4 edits: a byte changes, comes or goes, or the end is cut. A parser gets
/// further with it than with any bytes. An edit can undo another one.
///
/// # Errors
/// The error of the input.
pub fn mutated(input: &mut Unstructured<'_>, valid: &[u8]) -> Result<Vec<u8>> {
    let mut edited = valid.to_vec();
    for _ in 0..input.int_in_range(1..=4_u8)? {
        let at = input.int_in_range(0..=edited.len())?;
        match input.int_in_range(0..=3_u8)? {
            0 => {
                if let Some(byte) = edited.get_mut(at) {
                    *byte ^= input.int_in_range(1..=u8::MAX)?;
                }
            }
            1 => edited.insert(at, input.arbitrary()?),
            2 => {
                if at < edited.len() {
                    edited.remove(at);
                }
            }
            _ => edited.truncate(at),
        }
    }
    Ok(edited)
}

/// `valid` with 1 to 4 bytes of another value, each at its place. The form of a binary frame
/// stays, so a parser often takes it, with another meaning.
///
/// # Errors
/// The error of the input.
///
/// # Panics
/// If `valid` is empty.
pub fn overwritten(input: &mut Unstructured<'_>, valid: &[u8]) -> Result<Vec<u8>> {
    let mut edited = valid.to_vec();
    for _ in 0..input.int_in_range(1..=4_u8)? {
        let at = input.int_in_range(0..=edited.len() - 1)?;
        edited[at] = input.arbitrary()?;
    }
    Ok(edited)
}

/// Text of the characters of `charset`, with a count of characters in `length`.
///
/// # Errors
/// If `charset` is empty.
///
/// # Panics
/// If `length` is empty.
pub fn text(
    input: &mut Unstructured<'_>,
    length: RangeInclusive<usize>,
    charset: &str,
) -> Result<String> {
    let characters: Vec<char> = charset.chars().collect();
    collection(input, length, |input| input.choose(&characters).copied())
}

/// A character whose UTF-8 width is 1, 2, 3 or 4 bytes, each width as likely as the others.
///
/// # Errors
/// None in practice: each number of the four ranges is a character.
pub fn unicode_char(input: &mut Unstructured<'_>) -> Result<char> {
    let number: u32 = match input.int_in_range(1_u8..=4)? {
        1 => input.int_in_range(0..=0x7f)?,
        2 => input.int_in_range(0x80..=0x7ff)?,
        // The 0x800 surrogates are no characters, so the range skips them.
        3 => {
            let number = input.int_in_range(0x800..=0xf7ff)?;
            if number < 0xd800 {
                number
            } else {
                number + 0x800
            }
        }
        _ => input.int_in_range(0x1_0000..=0x10_ffff)?,
    };
    char::from_u32(number).ok_or(Error::IncorrectFormat)
}

/// Text of any characters, with a count of characters in `length`. See [`unicode_char`].
///
/// # Errors
/// The error of [`unicode_char`].
///
/// # Panics
/// If `length` is empty.
pub fn unicode_text(input: &mut Unstructured<'_>, length: RangeInclusive<usize>) -> Result<String> {
    collection(input, length, unicode_char)
}
