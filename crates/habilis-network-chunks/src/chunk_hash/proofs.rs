//! Kani proofs of the hex digest parser.

use std::array;

use crate::chunk_hash;

/// A 64-byte string decodes to a digest exactly when every byte is a hex digit, and the digest then
/// spells the bytes. The parser reads bytes, so no input can land inside a multibyte character.
#[kani::proof]
#[kani::unwind(70)]
fn sixty_four_bytes_decode_exactly_when_every_byte_is_a_hex_digit() {
    let bytes: [u8; 64] = array::from_fn(|_| kani::any());

    let decoded = chunk_hash::decode_hex(&bytes);

    let mut all_hex = true;
    for byte in bytes {
        all_hex &= byte.is_ascii_hexdigit();
    }
    assert_eq!(decoded.is_some(), all_hex, "only hex digits decode");
    if let Some(digest) = decoded {
        let at: usize = kani::any_where(|at: &usize| *at < 32);
        let high = chunk_hash::hex_nibble(bytes[2 * at]).expect("a hex digit has a value");
        let low = chunk_hash::hex_nibble(bytes[2 * at + 1]).expect("a hex digit has a value");
        assert_eq!(
            digest[at],
            (high << 4) | low,
            "each pair of digits spells one byte of the digest"
        );
    }
    kani::cover!(all_hex, "a valid digest");
    kani::cover!(!all_hex, "a byte that is no digit");
}
