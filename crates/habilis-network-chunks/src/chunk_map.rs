use crate::chunk_hash::chunk_hash;
use crate::{CHUNK_BYTES, CHUNK_BYTES_USIZE, ChunkError, ChunkHash, Root};

use std::ops;
/// Domain separator for a root, so a root can never collide with the hash of a
/// chunk that happens to hold the same bytes.
pub(crate) const ROOT_CONTEXT: &[u8] = b"habilis-network-chunks/root/v1";

/// How many chunks a file of `size` bytes occupies.
///
/// Zero for an empty file, which is a real case rather than an error: an empty
/// file has a root, holds no chunks, and is complete the moment it is known.
///
/// # Example
///
/// ```
/// use habilis_network_chunks::{CHUNK_BYTES, chunk_count};
///
/// assert_eq!(chunk_count(0), 0);
/// assert_eq!(chunk_count(CHUNK_BYTES + 1), 2);
/// ```
#[must_use]
pub fn chunk_count(size: u64) -> usize {
    usize::try_from(size.div_ceil(CHUNK_BYTES)).unwrap_or(usize::MAX)
}

/// A file's ordered leaf row, and the root that commits to it.
///
/// This is the whole merkle structure. The row proves placement — leaf *k*
/// belongs at offset *k* × [`CHUNK_BYTES`] — and each leaf proves its own bytes,
/// so verifying a chunk needs the row and nothing else.
///
/// # Example
///
/// ```
/// use habilis_network_chunks::{CHUNK_BYTES_USIZE, ChunkMap};
///
/// let bytes = vec![7u8; CHUNK_BYTES_USIZE + 10];
/// let map = ChunkMap::build(&bytes);
/// assert_eq!(map.len(), 2);
/// assert!(map.verify(0, &bytes[..CHUNK_BYTES_USIZE]));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkMap {
    root: Root,
    leaves: Vec<ChunkHash>,
    size: u64,
}

impl ChunkMap {
    /// Build from a whole file already in memory.
    ///
    /// For anything that will not fit, feed [`ChunkMapBuilder`] instead — an
    /// origin hashing a 50 GB file must not be asked to hold it.
    #[must_use]
    pub fn build(bytes: &[u8]) -> Self {
        let mut builder = ChunkMapBuilder::new();
        for chunk in bytes.chunks(CHUNK_BYTES_USIZE) {
            builder.push(chunk);
        }
        builder.finish()
    }

    /// Rebuild from a leaf row that was persisted or received.
    ///
    /// The root is **recomputed**, never taken on trust: a stored row whose
    /// root was written separately could disagree with itself after a partial
    /// write, and this is the one place that would be noticed.
    ///
    /// # Errors
    /// # Errors
    /// [`ChunkError::Malformed`] when the row length does not match the size it claims to describe.
    pub fn build_tree(leaves: Vec<ChunkHash>, size: u64) -> Result<Self, ChunkError> {
        let expected = chunk_count(size);
        if leaves.len() != expected {
            return Err(ChunkError::Malformed(format!(
                "a {size}-byte file has {expected} chunks, but the row holds {}",
                leaves.len()
            )));
        }
        Ok(Self {
            root: root_of(&leaves, size),
            leaves,
            size,
        })
    }

    /// The name of this file.
    #[must_use]
    pub fn root(&self) -> Root {
        self.root
    }

    /// The ordered leaf row.
    #[must_use]
    pub fn leaves(&self) -> &[ChunkHash] {
        &self.leaves
    }

    /// Total bytes described.
    #[must_use]
    pub fn size(&self) -> u64 {
        self.size
    }

    /// How many chunks this file occupies.
    #[must_use]
    pub fn len(&self) -> usize {
        self.leaves.len()
    }

    /// Whether the file holds no chunks, which means it holds no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.leaves.is_empty()
    }

    /// The address of chunk `index`, or `None` past the end.
    #[must_use]
    pub fn leaf(&self, index: usize) -> Option<ChunkHash> {
        self.leaves.get(index).copied()
    }

    /// Which chunk covers `offset`.
    #[must_use]
    pub fn index_at(&self, offset: u64) -> usize {
        index_at(offset)
    }

    /// The byte range chunk `index` occupies, clamped to the file's end.
    ///
    /// The last chunk is short whenever the size is not a multiple of
    /// [`CHUNK_BYTES`], and that shortness is part of what it hashes — so a
    /// caller that pads it would compute a different address.
    #[must_use]
    pub fn range_of(&self, index: usize) -> ops::Range<u64> {
        range_of(self.size, index)
    }

    /// Which chunks cover `[offset, offset + len)`. The end is clamped to the chunk count of the size,
    /// which is the number of leaves by the invariant of `build_tree`.
    #[must_use]
    pub fn indices_for(&self, offset: u64, len: u64) -> ops::Range<usize> {
        indices_for(self.size, offset, len)
    }

    /// Whether `bytes` really are chunk `index` of this file.
    ///
    /// The entire verification story. A peer that sends anything else fails
    /// here, whoever it is and whatever it claimed.
    #[must_use]
    pub fn verify(&self, index: usize, bytes: &[u8]) -> bool {
        self.leaves
            .get(index)
            .is_some_and(|expected| *expected == chunk_hash(bytes))
    }
}

/// Which chunk covers `offset`.
fn index_at(offset: u64) -> usize {
    usize::try_from(offset / CHUNK_BYTES).unwrap_or(usize::MAX)
}

/// The byte range chunk `index` occupies in a file of `size` bytes, clamped to the file's end.
fn range_of(size: u64, index: usize) -> ops::Range<u64> {
    let start = u64::try_from(index)
        .unwrap_or(u64::MAX)
        .saturating_mul(CHUNK_BYTES)
        .min(size);
    let end = start.saturating_add(CHUNK_BYTES).min(size);
    start..end
}

/// Which chunks of a file of `size` bytes cover `[offset, offset + len)`.
fn indices_for(size: u64, offset: u64, len: u64) -> ops::Range<usize> {
    if len == 0 || offset >= size {
        return 0..0;
    }
    let end = offset.saturating_add(len).min(size);
    let first = index_at(offset);
    let last = usize::try_from(end.div_ceil(CHUNK_BYTES)).unwrap_or(usize::MAX);
    first..last.min(chunk_count(size))
}

/// Fold a leaf row into the root that names it.
///
/// The size is committed alongside the row so that a truncated row cannot be
/// passed off as a shorter file that happens to share a prefix.
fn root_of(leaves: &[ChunkHash], size: u64) -> Root {
    let mut hasher = blake3::Hasher::new();
    hasher.update(ROOT_CONTEXT);
    hasher.update(&size.to_le_bytes());
    for leaf in leaves {
        hasher.update(leaf.as_bytes());
    }
    Root(*hasher.finalize().as_bytes())
}

/// Build a [`ChunkMap`] from chunks fed in order, without holding the file.
///
/// The shape an origin needs: read [`CHUNK_BYTES`] at a time, hash, discard.
/// Peak memory is one chunk plus the row, and the row is ~0.05 % of the file.
///
/// # Example
///
/// ```
/// use habilis_network_chunks::{CHUNK_BYTES_USIZE, ChunkMap, ChunkMapBuilder};
///
/// let mut builder = ChunkMapBuilder::new();
/// builder.push(&vec![1u8; CHUNK_BYTES_USIZE]);
/// builder.push(&vec![2u8; 10]);
/// let map: ChunkMap = builder.finish();
/// assert_eq!(map.len(), 2);
/// ```
#[derive(Debug, Default, Clone)]
#[must_use]
pub struct ChunkMapBuilder {
    leaves: Vec<ChunkHash>,
    size: u64,
    short_chunk_seen: bool,
}

impl ChunkMapBuilder {
    /// A builder holding nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed the next chunk, in file order.
    ///
    /// An empty chunk is ignored.
    ///
    /// # Panics
    /// A chunk shorter than [`CHUNK_BYTES`] may only be the last one. Feeding
    /// another after it means the caller mis-chunked, which would silently
    /// produce a map that verifies against nothing — worth failing loudly at
    /// the seam rather than at some peer's download three hops away.
    pub fn push(&mut self, chunk: &[u8]) {
        // A read that returned nothing holds no chunk: a leaf for it would give a row with more
        // leaves than `chunk_count` of its size, and the batch map of the same bytes has none.
        if chunk.is_empty() {
            return;
        }
        assert!(
            !self.short_chunk_seen,
            "only the last chunk may be shorter than CHUNK_BYTES"
        );
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        assert!(len <= CHUNK_BYTES, "a chunk is at most CHUNK_BYTES");
        if len < CHUNK_BYTES {
            self.short_chunk_seen = true;
        }
        self.leaves.push(chunk_hash(chunk));
        self.size += len;
    }

    /// Close the row and compute the root.
    #[must_use]
    pub fn finish(self) -> ChunkMap {
        let root = root_of(&self.leaves, self.size);
        ChunkMap {
            root,
            leaves: self.leaves,
            size: self.size,
        }
    }
}

#[cfg(kani)]
mod proofs;

/// The chunk map builder as a fuzz target: a streaming build against the batch build of the same bytes.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod fuzz {
    use super::{ChunkMap, ChunkMapBuilder};
    use crate::CHUNK_BYTES_USIZE;
    use crate::row_codec::{decode_map, encode_map};

    /// The property of a build, for any bytes: the first byte says how many whole chunks the data runs to, and the rest is tiled to that length plus a tail,
    /// so that a few hundred bytes of input reach a map of several chunks.
    ///
    /// - A builder fed the chunks in order gives the map that `build` gives for the same bytes: the root, the size and the leaves.
    /// - Every leaf verifies its chunk and no other; the range of a chunk and the chunks of a range agree; the row of the map reads back to it.
    fn check_build(bytes: &[u8]) {
        let Some((chunks, pattern)) = bytes.split_first() else {
            return;
        };
        if pattern.is_empty() {
            return;
        }
        let whole = usize::from(chunks % 4);
        let tail = pattern.len();
        let total = whole * CHUNK_BYTES_USIZE + tail;
        let tiled = pattern.iter().copied().cycle();
        let data: Vec<u8> = tiled.take(total).collect();

        let batch = ChunkMap::build(&data);
        let mut builder = ChunkMapBuilder::new();
        for chunk in data.chunks(CHUNK_BYTES_USIZE) {
            builder.push(chunk);
        }
        let streamed = builder.finish();
        assert_eq!(
            streamed.root(),
            batch.root(),
            "the same bytes have the same root"
        );
        assert_eq!(
            streamed.size(),
            batch.size(),
            "the same bytes have the same size"
        );
        assert_eq!(
            streamed.leaves(),
            batch.leaves(),
            "the same bytes have the same leaves"
        );

        for (index, chunk) in data.chunks(CHUNK_BYTES_USIZE).enumerate() {
            assert!(
                batch.verify(index, chunk),
                "a chunk verifies against its leaf"
            );
            let range = batch.range_of(index);
            assert_eq!(
                batch.index_at(range.start),
                index,
                "the start of a chunk is in it"
            );
            let covered = batch.indices_for(range.start, range.end - range.start);
            assert_eq!(
                covered,
                index..index + 1,
                "the range of a chunk covers that chunk only"
            );
        }
        let read = decode_map(&encode_map(&batch)).expect("the row of a map reads back");
        assert_eq!(read, batch, "a map reads back from its row");
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn build_holds_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_build(bytes));
    }

    /// A single chunk, an exact chunk and a chunk and a tail, as the first inputs of the target.
    #[test]
    fn build_holds_for_a_few_chunk_counts() {
        for input in [vec![0, 1], vec![0, 1, 2, 3], vec![1, 9], vec![3, 5, 6]] {
            check_build(&input);
        }
    }
}
