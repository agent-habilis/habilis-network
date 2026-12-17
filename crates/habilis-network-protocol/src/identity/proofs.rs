//! Kani proofs of the hex codec and the identity proof framing.

use crate::identity;

/// The lowercase hex of any 32 bytes decodes back to them.
#[kani::proof]
#[kani::unwind(66)]
fn lower_hex_decodes_what_it_encodes() {
    let bytes: [u8; 32] = kani::any();

    let text = identity::encode_lower_hex_32(&bytes);

    assert_eq!(
        identity::decode_lower_hex_bytes(&text),
        Some(bytes),
        "encode then decode is the identity"
    );
}

/// A 64 byte text that decodes is the lowercase hex of its bytes: the decoder accepts one spelling,
/// so two texts never name one key.
#[kani::proof]
#[kani::unwind(66)]
fn lower_hex_accepts_only_its_own_spelling() {
    let text: [u8; 64] = kani::any();

    if let Some(bytes) = identity::decode_lower_hex_bytes(&text) {
        assert_eq!(
            identity::encode_lower_hex_32(&bytes),
            text,
            "a text that decodes is the canonical spelling of its bytes"
        );
        kani::cover!(true, "a canonical text is reachable");
    }
}

/// A text that is not 64 bytes never decodes.
#[kani::proof]
#[kani::unwind(3)]
fn lower_hex_refuses_a_wrong_length() {
    let text: [u8; 8] = kani::any();
    let length: usize = kani::any_where(|length: &usize| *length <= text.len());

    assert!(
        identity::decode_lower_hex_bytes(&text[..length]).is_none(),
        "a text that is not 64 bytes is no key"
    );
}
