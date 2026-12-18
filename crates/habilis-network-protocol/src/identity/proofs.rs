//! Kani proofs of the hex codec and the identity proof framing.

use crate::js_number::MAX_SAFE_INTEGER;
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
    kani::cover!(bytes == [0; 32], "the all zero key is reachable");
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
    kani::cover!(length == 0, "the empty text is reachable");
    kani::cover!(length == 65, "a text one byte too long is reachable");
}

/// A run is at most 2^53 - 1, whose decimal text is 16 digits, so the wire text of a proof (64 hex
/// digits of key, the run, 128 of signature, and 2 separators) never passes `MAX_TEXT_LEN`.
#[kani::proof]
#[kani::unwind(23)]
fn the_run_of_a_proof_fits_its_wire_text_bound() {
    let run: u64 = kani::any_where(|run: &u64| *run <= MAX_SAFE_INTEGER);

    let digits = run.to_string().len();

    assert!(
        64 + digits + 128 + 2 <= identity::IdentityProof::MAX_TEXT_LEN,
        "a proof with any run fits the bound that decode enforces"
    );
    kani::cover!(
        digits == 16,
        "a run of 16 digits, the longest, is reachable"
    );
}

/// Injectivity over every string length is a manual argument: the lengths are written ahead of
/// the strings, so the reading is unique, and this proof checks the layout for one byte of nickname
/// and one of mesh (a second call or a symbolic length takes it past 150 s).
///
/// Reads the signed bytes of a claim back into the claim: a decoder that checks the label, takes the
/// session key, then the nickname and the mesh each behind a big endian 4 byte length, then the run,
/// and finds nothing after it. A left inverse of `claim_bytes` is injective: the same joined text cut
/// at two places, strings with zero bytes or colons, and a dropped or zeroed field all give different
/// bytes.
fn assert_reads_back(nickname: &[u8], mesh: &[u8]) {
    let session_bytes: [u8; 32] = [9; 32];
    let run: u64 = kani::any();
    let session = AuthorKey::from(session_bytes);

    let bytes = identity::claim_bytes(&session, nickname, mesh, run);

    let label = b"habilis-mesh/identity-proof/v2";
    assert_eq!(&bytes[..label.len()], label, "the label opens the claim");
    let at = label.len() + 32;
    assert_eq!(
        &bytes[label.len()..at],
        &session_bytes,
        "the session key is read back"
    );
    let read_len = |from: usize| {
        let field = [
            bytes[from],
            bytes[from + 1],
            bytes[from + 2],
            bytes[from + 3],
        ];
        usize::try_from(u32::from_be_bytes(field)).unwrap_or(usize::MAX)
    };
    assert_eq!(
        read_len(at),
        nickname.len(),
        "the nickname length is read back"
    );
    let nickname_end = at + 4 + nickname.len();
    assert_eq!(
        &bytes[at + 4..nickname_end],
        nickname,
        "the nickname is read back"
    );
    assert_eq!(
        read_len(nickname_end),
        mesh.len(),
        "the mesh length is read back"
    );
    let mesh_end = nickname_end + 4 + mesh.len();
    assert_eq!(
        &bytes[nickname_end + 4..mesh_end],
        mesh,
        "the mesh is read back"
    );
    let run_end = mesh_end + 8;
    assert_eq!(
        &bytes[mesh_end..run_end],
        &run.to_be_bytes(),
        "the run is read back"
    );
    assert_eq!(bytes.len(), run_end, "nothing follows the run");
}

/// The claim reads back for one byte of nickname and one of mesh. Injectivity over every string
/// length is a manual argument, not a proof: a second call or a symbolic length passes 150 s.
#[kani::proof]
#[kani::unwind(90)]
fn the_signed_bytes_read_back_for_one_byte_each() {
    let nickname: [u8; 1] = kani::any();
    let mesh: [u8; 1] = kani::any();

    assert_reads_back(&nickname, &mesh);
    kani::cover!(nickname == mesh, "equal strings are reachable");
}
