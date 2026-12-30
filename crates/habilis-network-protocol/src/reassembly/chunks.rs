use super::split;

/// The chunks of a body that [`split_body`](super::split_body) cut, in order. Each chunk is a
/// slice of the body, so the iterator allocates nothing.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::reassembly::split_body;
///
/// let chunks = split_body("héllo wörld", 6).expect("a small body fits the shard cap");
/// assert_eq!(chunks.len(), 3, "the iterator knows its length");
/// assert_eq!(chunks.collect::<String>(), "héllo wörld");
/// ```
#[derive(Debug, Clone)]
#[must_use = "an iterator does nothing until it is read"]
pub struct Chunks<'body> {
    rest: &'body str,
    budget: usize,
    remaining: usize,
}

impl<'body> Chunks<'body> {
    /// The chunks of `body` at `budget`, when the caller has counted `remaining` of them.
    pub(super) fn new(body: &'body str, budget: usize, remaining: usize) -> Self {
        Self {
            rest: body,
            budget,
            remaining,
        }
    }
}

impl<'body> Iterator for Chunks<'body> {
    type Item = &'body str;

    fn next(&mut self) -> Option<&'body str> {
        if self.remaining == 0 {
            return None;
        }
        let (chunk, rest) = self.rest.split_at(split::chunk_len(self.rest, self.budget));
        self.rest = rest;
        self.remaining -= 1;
        Some(chunk)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl ExactSizeIterator for Chunks<'_> {}
