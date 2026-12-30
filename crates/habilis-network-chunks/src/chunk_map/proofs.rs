//! Kani proofs of the chunk range math.

use crate::chunk_map::ChunkMapBuilder;
use crate::{CHUNK_BYTES, CHUNK_BYTES_USIZE, ChunkHash, chunk_count, chunk_map};

/// The length of a chunk one byte longer than the longest that a file has.
const LONG_CHUNK: usize = CHUNK_BYTES_USIZE + 1;

/// Any hash, in place of blake3.
#[expect(
    dead_code,
    reason = "only a `kani::stub` attribute names it, and rustc counts no attribute as a use"
)]
fn any_hash(_bytes: &[u8]) -> ChunkHash {
    ChunkHash::from_bytes([kani::any(); 32])
}

/// The contract of `push`: a chunk after a short one, and a chunk that is too long, always panic, and no other chunk
/// does. An empty read is never refused. `should_panic` would pass when one bad chunk panics.
#[kani::proof_for_contract(ChunkMapBuilder::push)]
#[kani::stub(crate::chunk_hash::chunk_hash, any_hash)]
fn a_push_panics_exactly_for_a_misplaced_or_too_long_chunk() {
    let mut builder = ChunkMapBuilder {
        leaves: Vec::new(),
        size: kani::any(),
        short_chunk_seen: kani::any(),
    };
    let len: usize = kani::any_where(|len: &usize| *len <= LONG_CHUNK);
    let bytes: Vec<u8> = vec![0; LONG_CHUNK];

    builder.push(&bytes[..len]);

    kani::cover!(
        len == 0 && builder.short_chunk_seen,
        "an empty read after the last chunk"
    );
    kani::cover!(len == CHUNK_BYTES_USIZE, "a full chunk");
    kani::cover!(len > 0 && builder.short_chunk_seen, "the short last chunk");
}

/// The range of a chunk starts on its fixed offset, ends at the chunk width or the file end, and a
/// chunk past the last is an empty range at the end, for every file size and index.
#[kani::proof]
fn a_chunk_range_is_its_fixed_slice_clamped_to_the_file() {
    let size: u64 = kani::any();
    let index: usize = kani::any();

    let range = chunk_map::range_of(size, index);

    assert!(range.start <= range.end, "a range never runs backwards");
    assert!(range.end <= size, "a range never passes the file end");
    assert!(
        range.end - range.start <= CHUNK_BYTES,
        "a range is at most one chunk"
    );
    if index < chunk_count(size) {
        assert_eq!(
            range.start,
            u64::try_from(index).expect("a chunk index fits a u64") * CHUNK_BYTES,
            "chunk k starts at k times the chunk width"
        );
        assert_eq!(
            range.end - range.start,
            (size - range.start).min(CHUNK_BYTES),
            "a chunk is full width, or what is left of the file"
        );
        assert!(range.end > range.start, "a chunk of the file holds a byte");
    } else {
        assert_eq!(range.start, range.end, "a chunk past the last is empty");
    }
    kani::cover!(
        index.saturating_add(1) == chunk_count(size) && size % CHUNK_BYTES != 0,
        "a short last chunk"
    );
    kani::cover!(index >= chunk_count(size), "an index past the end");
}

/// The chunks that cover a byte range are exactly the ones that hold its first and its last byte, never
/// more than the file has, and a range with no byte of the file covers nothing.
#[kani::proof]
fn the_covering_chunks_hold_the_first_and_the_last_byte_of_the_range() {
    let size: u64 = kani::any();
    let offset: u64 = kani::any();
    let len: u64 = kani::any();

    let covering = chunk_map::indices_for(size, offset, len);

    assert!(covering.end <= chunk_count(size), "no chunk past the last");
    assert!(
        covering.start <= covering.end,
        "the range never runs backwards"
    );
    if len == 0 || offset >= size {
        assert!(covering.is_empty(), "no byte of the file, no chunk");
    } else {
        let last_byte = offset.saturating_add(len).min(size) - 1;
        assert_eq!(
            covering.start,
            usize::try_from(offset / CHUNK_BYTES).expect("a chunk index fits a usize"),
            "the first chunk holds the first byte"
        );
        assert_eq!(
            covering.end,
            usize::try_from(last_byte / CHUNK_BYTES).expect("a chunk index fits a usize") + 1,
            "the last chunk holds the last byte"
        );
    }
    kani::cover!(covering.len() > 1, "a range over several chunks");
    kani::cover!(
        len > 0 && offset < size && covering.len() == 1,
        "a range inside one chunk"
    );
}
