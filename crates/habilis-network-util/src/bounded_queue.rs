//! A fixed-capacity FIFO queue: pushing when full **rejects the new item**
//! (nothing is evicted). The bounded building block for `pending_outbound`
//! (the while-unmeshed send backlog) so it can't grow without limit.
//!
//! Rejecting the newest rather than evicting the oldest matters: the items are
//! a per-author send chain (`seq`/`prev` hash-linked) replayed in order on
//! connect. Dropping a *middle* item would orphan its `seq` and leave peers a
//! dangling `prev`/parent; keeping an unbroken oldest-first prefix does not.
//!
//! Distinct from [`super::bounded_fifo_set::BoundedFifoSet`]: this keeps
//! duplicates and order matters (every item is later replayed in FIFO order),
//! and it is drained whole rather than queried for membership.

use std::collections::VecDeque;

use std::mem;
/// A first-in, first-out queue of at most `capacity` items. It keeps duplicates, and a push is
/// rejected when the queue is full.
///
/// # Examples
///
/// A full queue refuses a new item until its items are taken.
///
/// ```
/// use habilis_network_util::bounded_queue::BoundedQueue;
///
/// let mut queue = BoundedQueue::new(1);
/// assert!(queue.push(1));
/// assert!(!queue.push(2));
/// assert_eq!(queue.take().len(), 1);
/// assert!(queue.is_empty());
/// ```
#[derive(Debug, Clone)]
pub struct BoundedQueue<T> {
    capacity: usize,
    queue: VecDeque<T>,
}

impl<T> BoundedQueue<T> {
    #[must_use]
    /// An empty queue that holds at most `capacity` items.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue: VecDeque::new(),
        }
    }

    /// Append `item` if there is room. Returns `true` if stored, `false` if
    /// the queue is already at `capacity` (the item is **rejected** and the
    /// existing oldest-first run is left intact — see the module docs for why
    /// reject-newest beats evict-oldest for an ordered send chain).
    pub fn push(&mut self, item: T) -> bool {
        if self.queue.len() >= self.capacity {
            return false;
        }
        self.queue.push_back(item);
        true
    }

    /// Take everything in FIFO order, leaving the queue empty.
    pub fn take(&mut self) -> VecDeque<T> {
        mem::take(&mut self.queue)
    }

    #[must_use]
    /// The number of items.
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    #[must_use]
    /// Whether the queue holds no items.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Free slots before [`push`](Self::push) starts rejecting. Used to admit a
    /// whole multipart body atomically (all parts or none), so a half-buffered
    /// body never reaches peers.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.capacity - self.queue.len()
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::BoundedQueue;

    /// Every sequence of eight pushes and takes on queues of one to three: a take gives exactly the pushes that were stored since the last take,
    /// oldest first, and leaves the whole capacity free; a push that does not fit is the one refused. Kani cannot
    /// hold the `VecDeque` that `take` swaps out within any reasonable time, so the interleavings are walked here.
    #[test]
    fn a_take_gives_the_stored_pushes_in_order_and_frees_the_whole_capacity() {
        for capacity in 1..=3usize {
            for sequence in 0..256u32 {
                let mut queue: BoundedQueue<u8> = BoundedQueue::new(capacity);
                let mut expected: Vec<u8> = Vec::new();
                for step in 0..8u8 {
                    if sequence & (1 << step) != 0 {
                        let stored = queue.push(step);
                        assert_eq!(
                            stored,
                            expected.len() < capacity,
                            "stored exactly while there is room"
                        );
                        if stored {
                            expected.push(step);
                        }
                    } else {
                        let taken: Vec<u8> = queue.take().into_iter().collect();
                        assert_eq!(
                            taken, expected,
                            "a take gives the stored pushes, oldest first"
                        );
                        assert_eq!(queue.remaining(), capacity, "and frees the whole capacity");
                        expected.clear();
                    }
                    assert_eq!(
                        queue.len(),
                        expected.len(),
                        "the queue holds what was stored since the last take"
                    );
                }
            }
        }
    }

    #[test]
    fn push_rejects_newest_when_full() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = BoundedQueue::new(2);
        assert!(queue.push(1u32), "a push into an empty queue is accepted");
        assert!(queue.push(2), "a push past capacity is rejected");
        assert!(!queue.push(3), "rejected when full — nothing evicted");
        let taken: Vec<_> = queue.take().into_iter().collect();
        assert_eq!(
            taken,
            vec![1, 2],
            "the oldest-first prefix is retained intact",
        );
    }

    #[test]
    fn take_empties_in_fifo_order() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = BoundedQueue::new(8);
        assert!(queue.push("a"), "a push of a is accepted");
        assert!(queue.push("b"), "a push of b is accepted");
        let taken: Vec<_> = queue.take().into_iter().collect();
        assert_eq!(taken, vec!["a", "b"], "the queue drains in fifo order");
        assert!(queue.take().is_empty(), "second take is empty");
    }

    #[test]
    fn stays_capped_under_churn() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = BoundedQueue::new(10);
        let mut stored = 0;
        for value in 0..1000u32 {
            if queue.push(value) {
                stored += 1;
            }
        }
        assert_eq!(stored, 10, "only a capacity's worth is ever accepted");
        assert_eq!(queue.take().len(), 10, "never exceeds capacity");
    }
}

#[cfg(test)]
mod count_tests {
    use super::BoundedQueue;

    /// The count of a queue, whether it is empty and the room that it has left each follow its pushes.
    #[test]
    fn the_length_the_emptiness_and_the_room_follow_the_pushes() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = BoundedQueue::new(3);
        assert!(queue.is_empty(), "a new queue is empty");
        assert_eq!(queue.len(), 0, "no item");
        assert_eq!(queue.remaining(), 3, "all the room");
        assert!(queue.push(10u8), "the first push fits");
        assert!(!queue.is_empty(), "one item is not empty");
        assert_eq!(queue.len(), 1, "one item");
        assert_eq!(queue.remaining(), 2, "two places left");
        assert!(queue.push(11), "the second push fits");
        assert_eq!(queue.len(), 2, "two items");
        assert_eq!(queue.remaining(), 1, "one place left");
    }
}
