//! The wire vectors of the chunk plane: the fixtures are in `wire-vectors/` of the crate.

use habilis_network_chunks::{CHUNK_BYTES, ChunkHash, ChunkMap, Root, chunk_hash};

use super::answer_check::{decode_chunk, decode_map};
use super::chunk_answer::{ABSENT, encode_chunk, encode_map};
use super::chunk_request::ChunkRequest;
use crate::row::{Row, bytes_of, hex_of};

/// A map of three chunks, the last of one byte, with leaves that are fixed bytes.
fn map() -> ChunkMap {
    let leaves = vec![
        ChunkHash::from_bytes([1; 32]),
        ChunkHash::from_bytes([2; 32]),
        ChunkHash::from_bytes([3; 32]),
    ];
    ChunkMap::build_tree(leaves, 2 * CHUNK_BYTES + 1).expect("three leaves fit the size")
}

/// The bytes of the one chunk of the chunk answer.
const CHUNK: [u8; 1] = [0xaa];

/// The requests: the tag, the root, and for a chunk the index as four bytes, little endian.
const REQUESTS: &[Row<ChunkRequest>] = &[
    Row {
        file: "chunk-request-map.hex",
        text: include_str!("../../wire-vectors/chunk-request-map.hex"),
        value: || ChunkRequest::Map(Root::from_bytes([7; 32])),
    },
    Row {
        file: "chunk-request-chunk.hex",
        text: include_str!("../../wire-vectors/chunk-request-chunk.hex"),
        value: || ChunkRequest::Chunk {
            root: Root::from_bytes([7; 32]),
            index: 0x0403_0201,
        },
    },
];

/// The answers, as the bytes that a holder writes: absent is one zero byte, the same for a root that is not held and a chunk
/// that is not kept; a map is the tag, the size as eight bytes little endian, then one hash for each chunk; a chunk is the tag
/// and its bytes.
const ANSWERS: &[Row<Vec<u8>>] = &[
    Row {
        file: "chunk-answer-absent.hex",
        text: include_str!("../../wire-vectors/chunk-answer-absent.hex"),
        value: || ABSENT.to_vec(),
    },
    Row {
        file: "chunk-answer-map.hex",
        text: include_str!("../../wire-vectors/chunk-answer-map.hex"),
        value: || encode_map(&map()),
    },
    Row {
        file: "chunk-answer-chunk.hex",
        text: include_str!("../../wire-vectors/chunk-answer-chunk.hex"),
        value: || encode_chunk(&CHUNK),
    },
];

#[test]
fn a_request_is_written_as_its_fixture_and_read_back_from_it() {
    for row in REQUESTS {
        let request = (row.value)();

        assert_eq!(
            hex_of(&request.encode()),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
        assert_eq!(
            ChunkRequest::decode(&bytes_of(row.fixture())),
            Some(request),
            "{}: request",
            row.file
        );
    }
}

#[test]
fn an_answer_is_written_as_its_fixture_and_checked_by_the_asker() {
    for row in ANSWERS {
        let written = (row.value)();
        assert_eq!(
            hex_of(&written),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
    }
    let map = map();
    let fixture = ANSWERS[1].fixture();
    let decoded = decode_map(&bytes_of(fixture), map.root(), map.size()).expect("a map");
    assert_eq!(
        decoded.leaves(),
        map.leaves(),
        "{}: leaves",
        ANSWERS[1].file
    );

    let one_chunk = ChunkMap::build_tree(vec![chunk_hash(&CHUNK)], 1).expect("one leaf, one byte");
    let bytes = decode_chunk(&bytes_of(ANSWERS[2].fixture()), &one_chunk, 0).expect("a chunk");
    assert_eq!(bytes, CHUNK, "{}: bytes", ANSWERS[2].file);
}
