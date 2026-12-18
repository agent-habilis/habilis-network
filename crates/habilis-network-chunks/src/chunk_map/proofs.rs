//! Kani proofs of the chunk range math.

use crate::{CHUNK_BYTES, chunk_count, chunk_map};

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
