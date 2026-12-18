//! Kani proofs of the integrity fields of an inbound message.

use crate::messages::wire_in;

/// A message has a signer if and only if it has both a key and a signature: neither alone passes,
/// and a pair comes back unchanged.
#[kani::proof]
fn a_signer_is_a_key_and_a_signature_together_or_nothing() {
    let key: Option<u8> = if kani::any() { Some(kani::any()) } else { None };
    let signature: Option<u8> = if kani::any() { Some(kani::any()) } else { None };

    let paired = wire_in::pair_signer(key, signature);

    match (key, signature) {
        (Some(key_byte), Some(signature_byte)) => {
            assert_eq!(
                paired,
                Ok(Some((key_byte, signature_byte))),
                "a key with its signature is a signer"
            );
        }
        (None, None) => {
            assert_eq!(paired, Ok(None), "no key and no signature is unsigned");
        }
        (Some(_), None) | (None, Some(_)) => {
            assert!(paired.is_err(), "half of a signer is refused");
        }
    }
    kani::cover!(paired == Ok(None), "the unsigned form is reachable");
    kani::cover!(paired.is_err(), "a half signer is reachable");
}
