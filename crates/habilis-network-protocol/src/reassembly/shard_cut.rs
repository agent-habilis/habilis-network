use std::ops::Range;

/// Where each shard of a body that [`split_body`](super::split_body) cut ends. It holds no part of
/// the body, so a sender keeps it beside the body and makes the shards batch by batch.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::reassembly::split_body;
///
/// let body = "héllo wörld";
/// let cut = split_body(body, 6).expect("a small body fits the shard cap");
/// assert_eq!(cut.count(), 3);
/// assert_eq!(&body[cut.range(0)], "héllo");
/// assert_eq!(cut.chunks(body).collect::<String>(), body);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "the cut is the shards of the body"]
pub struct ShardCut {
    /// The byte offset in the body where each shard ends.
    ends: Vec<usize>,
}

impl ShardCut {
    /// The cut with these ends, which rise and are on borders of characters.
    pub(super) fn new(ends: Vec<usize>) -> Self {
        Self { ends }
    }

    /// The number of shards.
    #[must_use]
    pub fn count(&self) -> usize {
        self.ends.len()
    }

    /// The bytes of the body that shard `index` holds.
    ///
    /// # Panics
    /// `index` is not below [`Self::count`].
    #[must_use]
    pub fn range(&self, index: usize) -> Range<usize> {
        let start = index
            .checked_sub(1)
            .map_or(0, |previous| self.ends[previous]);
        start..self.ends[index]
    }

    /// The shards of `body`, in order, each a slice of it.
    ///
    /// # Panics
    /// The iterator panics when `body` is not the one that was cut and an end is not a border of
    /// one of its characters.
    pub fn chunks<'body>(&self, body: &'body str) -> impl ExactSizeIterator<Item = &'body str> {
        (0..self.count()).map(move |index| &body[self.range(index)])
    }
}
