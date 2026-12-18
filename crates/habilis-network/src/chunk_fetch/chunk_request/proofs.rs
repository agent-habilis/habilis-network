//! Kani proofs of the request of the chunk protocol.

use habilis_network_chunks::Root;

use crate::chunk_fetch::chunk_request::ChunkRequest;

/// The root of a request, element by element: `kani::any` of an array runs a loop.
fn any_root() -> Root {
    let mut bytes = [0u8; 32];
    for byte in &mut bytes {
        *byte = kani::any();
    }
    Root::from_bytes(bytes)
}

/// A request that is written reads back as it was, for every root and every index, and has the
/// length of its kind: a map request is a tag and a root, a chunk request adds the index.
#[kani::proof]
#[kani::unwind(40)]
fn a_request_reads_back_as_it_was_written() {
    let root = any_root();
    let index: u32 = kani::any();
    let chunk = ChunkRequest::Chunk { root, index };
    let map = ChunkRequest::Map(root);

    let chunk_bytes = chunk.encode();
    let map_bytes = map.encode();

    assert_eq!(map_bytes.len(), 33, "a map request is a tag and a root");
    assert_eq!(
        chunk_bytes.len(),
        37,
        "a chunk request is a tag, a root and an index"
    );
    assert_eq!(
        ChunkRequest::decode(&chunk_bytes),
        Some(chunk),
        "a chunk request reads back"
    );
    assert_eq!(
        ChunkRequest::decode(&map_bytes),
        Some(map),
        "a map request reads back"
    );
    kani::cover!(index == u32::MAX, "the last index is reachable");
    kani::cover!(index == 0, "the first index is reachable");
}

/// Bytes that decode to a request are the bytes of that request: a request has one spelling, so a
/// peer cannot name one chunk in two ways. The bytes are any 33 or 37, with any tag.
#[kani::proof]
#[kani::unwind(40)]
fn bytes_that_decode_are_the_bytes_that_the_request_encodes_to() {
    let mut bytes = [0u8; 37];
    for byte in &mut bytes {
        *byte = kani::any();
    }
    let length: usize = kani::any_where(|length: &usize| *length <= bytes.len());

    let decoded = ChunkRequest::decode(&bytes[..length]);

    if let Some(request) = decoded {
        assert_eq!(
            request.encode(),
            bytes[..length].to_vec(),
            "the request has one spelling"
        );
        assert!(
            length == 33 || length == 37,
            "a request has one of two lengths"
        );
    }
    kani::cover!(
        decoded.is_some() && length == 37,
        "a chunk request that decodes is reachable"
    );
    kani::cover!(
        decoded.is_some() && length == 33,
        "a map request that decodes is reachable"
    );
    kani::cover!(decoded.is_none(), "bytes that are no request are reachable");
}
