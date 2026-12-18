//! The wire vectors of the chunk plane: the fixtures are in `wire-vectors/` of the crate.

use habilis_network_chunks::{CHUNK_BYTES, ChunkHash, ChunkMap, Root, chunk_hash};

use super::answer_check::{decode_chunk, decode_map};
use super::chunk_answer::{ABSENT, encode_chunk, encode_map};
use super::chunk_request::ChunkRequest;

/// The lowercase hex of `bytes`, the form of a fixture of bytes.
fn hex_of(bytes: &[u8]) -> String {
    let digits: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    digits.concat()
}

/// The bytes of a hex fixture: one line of lowercase hex.
fn bytes_of(fixture: &str) -> Vec<u8> {
    let hex = fixture.trim_end();
    assert_eq!(
        hex,
        hex.to_lowercase(),
        "a fixture of bytes is lowercase hex"
    );
    assert_eq!(hex.len() % 2, 0, "a fixture of bytes has whole bytes");
    let starts = (0..hex.len()).step_by(2);
    let pairs: Vec<&str> = starts.map(|at| &hex[at..at + 2]).collect();
    pairs
        .iter()
        .map(|pair| u8::from_str_radix(pair, 16).expect("a fixture of bytes is hex"))
        .collect()
}

/// A map of three chunks, the last of one byte, with leaves that are fixed bytes.
fn map() -> ChunkMap {
    let leaves = vec![
        ChunkHash::from_bytes([1; 32]),
        ChunkHash::from_bytes([2; 32]),
        ChunkHash::from_bytes([3; 32]),
    ];
    ChunkMap::build_tree(leaves, 2 * CHUNK_BYTES + 1).expect("three leaves fit the size")
}

/// The request for a map: the tag, then the 32 bytes of the root.
#[test]
fn the_map_request_is_the_tag_and_the_root() {
    let request = ChunkRequest::Map(Root::from_bytes([7; 32]));
    let fixture = bytes_of(include_str!("../../wire-vectors/chunk-request-map.hex"));

    assert_eq!(
        hex_of(&request.encode()),
        hex_of(&fixture),
        "the request differs from wire-vectors/chunk-request-map.hex"
    );
    assert_eq!(
        ChunkRequest::decode(&fixture),
        Some(request),
        "the fixture holds another request"
    );
}

/// The request for a chunk: the tag, the root, then the index as four bytes, little endian.
#[test]
fn the_chunk_request_is_the_tag_the_root_and_the_index() {
    let request = ChunkRequest::Chunk {
        root: Root::from_bytes([7; 32]),
        index: 0x0403_0201,
    };
    let fixture = bytes_of(include_str!("../../wire-vectors/chunk-request-chunk.hex"));

    assert_eq!(
        hex_of(&request.encode()),
        hex_of(&fixture),
        "the request differs from wire-vectors/chunk-request-chunk.hex"
    );
    assert_eq!(
        ChunkRequest::decode(&fixture),
        Some(request),
        "the fixture holds another request"
    );
}

/// The answer of a holder with nothing to give: one byte, the same for a root that is not held and a chunk that is not kept.
#[test]
fn the_absent_answer_is_one_zero_byte() {
    let fixture = bytes_of(include_str!("../../wire-vectors/chunk-answer-absent.hex"));

    assert_eq!(
        hex_of(&ABSENT),
        hex_of(&fixture),
        "the answer differs from wire-vectors/chunk-answer-absent.hex"
    );
}

/// The answer to a map request: the tag, the size as eight bytes little endian, then one hash for each chunk.
#[test]
fn the_map_answer_is_the_tag_the_size_and_the_leaves() {
    let map = map();
    let fixture = bytes_of(include_str!("../../wire-vectors/chunk-answer-map.hex"));

    assert_eq!(
        hex_of(&encode_map(&map)),
        hex_of(&fixture),
        "the answer differs from wire-vectors/chunk-answer-map.hex"
    );
    let decoded = decode_map(&fixture, map.root(), map.size()).expect("the fixture is a map");
    assert_eq!(
        decoded.leaves(),
        map.leaves(),
        "the fixture holds other leaves"
    );
}

/// The answer to a chunk request: the tag, then the bytes of the chunk.
#[test]
fn the_chunk_answer_is_the_tag_and_the_bytes() {
    let fixture = bytes_of(include_str!("../../wire-vectors/chunk-answer-chunk.hex"));
    let bytes = vec![0xaa];
    let one_chunk =
        ChunkMap::build_tree(vec![chunk_hash(&bytes)], 1).expect("one leaf fits one byte");

    assert_eq!(
        hex_of(&encode_chunk(&bytes)),
        hex_of(&fixture),
        "the answer differs from wire-vectors/chunk-answer-chunk.hex"
    );
    assert_eq!(
        decode_chunk(&fixture, &one_chunk, 0).expect("the fixture is a chunk"),
        bytes,
        "the fixture holds other bytes"
    );
}
