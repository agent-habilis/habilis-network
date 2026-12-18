//! Kani proofs of the answers of the chunk plane, for every chunk body.

use crate::chunk_fetch::chunk_answer::{ABSENT, TAG_ABSENT, TAG_CHUNK, encode_chunk};

/// The answer to a chunk request is the tag of a chunk and the bytes of the chunk, and never the absent answer:
/// a requester that reads a one byte answer of the absent tag knows that the holder gave nothing, and no chunk
/// makes the holder say it by accident.
#[kani::proof]
#[kani::unwind(6)]
fn the_answer_to_a_chunk_request_is_never_the_absent_answer() {
    let bytes: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    let length: usize = kani::any_where(|count: &usize| *count <= 3);

    let answer = encode_chunk(&bytes[..length]);

    assert_eq!(
        answer.first(),
        Some(&TAG_CHUNK),
        "the answer begins with the tag of a chunk"
    );
    assert_ne!(
        answer.as_slice(),
        ABSENT.as_slice(),
        "no chunk makes the answer the absent answer"
    );
    assert_ne!(TAG_CHUNK, TAG_ABSENT, "the two tags differ");
    assert_eq!(
        &answer[1..],
        &bytes[..length],
        "the bytes of the chunk follow the tag, whole"
    );
    kani::cover!(length == 0, "an empty chunk is still not the absent answer");
    kani::cover!(length == 3, "a chunk of bytes");
}
