//! Kani proofs of the hex codec and the identity proof framing.

use crate::{AuthorKey, identity};

/// The lowercase hex of any 32 bytes decodes back to them.
#[kani::proof]
#[kani::unwind(33)]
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
    let byte: u8 = kani::any();
    let text = [byte; 66];
    let length: usize = kani::any_where(|length: &usize| *length <= text.len() && *length != 64);

    assert!(
        identity::decode_lower_hex_bytes(&text[..length]).is_none(),
        "a text that is not 64 bytes is no key"
    );
}

/// The decimal text of any run counter is at most 20 digits, so the wire text of a proof (64 hex
/// digits of key, the run, 128 of signature, and 2 separators) never passes `MAX_TEXT_LEN`.
#[kani::proof]
#[kani::unwind(23)]
fn the_run_of_a_proof_fits_its_wire_text_bound() {
    let run: u64 = kani::any();

    let digits = run.to_string().len();

    assert!(
        64 + digits + 128 + 2 <= identity::IdentityProof::MAX_TEXT_LEN,
        "a proof with any run fits the bound that decode enforces"
    );
    kani::cover!(digits == 20, "a run of 20 digits is reachable");
}

/// The nickname sits behind its 4 byte length, right after the label and the session key, so a
/// boundary that moves between the nickname and the mesh changes the length field: the same joined
/// text cut at two places is two claims.
#[kani::proof]
#[kani::unwind(40)]
fn a_moved_boundary_between_nickname_and_mesh_changes_the_length_field() {
    let session = AuthorKey::from([0; 32]);
    let joined: [u8; 2] = [kani::any(), kani::any()];
    let run: u64 = kani::any();

    let cut_at_zero = identity::claim_bytes(&session, &joined[..0], &joined[0..], run);
    let cut_at_one = identity::claim_bytes(&session, &joined[..1], &joined[1..], run);
    let cut_at_two = identity::claim_bytes(&session, &joined[..2], &joined[2..], run);

    let lengths = [
        cut_at_zero[62..66].to_vec(),
        cut_at_one[62..66].to_vec(),
        cut_at_two[62..66].to_vec(),
    ];
    assert!(
        lengths[0] != lengths[1] && lengths[1] != lengths[2] && lengths[0] != lengths[2],
        "two cuts of one text have two nickname lengths"
    );
    assert!(
        cut_at_zero.len() == cut_at_one.len() && cut_at_one.len() == cut_at_two.len(),
        "the total length is the same, so the length fields alone tell the claims apart"
    );
}
