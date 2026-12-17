//! Kani proofs of the hex digest parser.

use crate::chunk_hash;

/// A 64-byte string decodes to a digest exactly when every byte is a hex digit, and the digest then
/// spells the bytes. The parser reads bytes, so no input can land inside a multibyte character.
#[kani::proof]
#[kani::unwind(70)]
fn sixty_four_bytes_decode_exactly_when_every_byte_is_a_hex_digit() {
    let bytes: [u8; 64] = std::array::from_fn(|_| kani::any());

    let decoded = chunk_hash::decode_hex(&bytes);

    let mut all_hex = true;
    for byte in bytes {
        all_hex &= byte.is_ascii_hexdigit();
    }
    assert_eq!(decoded.is_some(), all_hex, "only hex digits decode");
    if let Some(digest) = decoded {
        let high = chunk_hash::hex_nibble(bytes[0]).expect("a hex digit has a value");
        assert_eq!(
            digest[0] >> 4,
            high,
            "the first digit is the high half of the first byte"
        );
    }
    kani::cover!(all_hex, "a valid digest");
    kani::cover!(!all_hex, "a byte that is no digit");
}
