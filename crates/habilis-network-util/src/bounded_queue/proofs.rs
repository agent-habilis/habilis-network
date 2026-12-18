//! Kani proofs of the bounded queue.

use crate::bounded_queue::BoundedQueue;

/// After any pushes, the items and the free slots add up to the capacity, the queue never holds
/// more than its capacity, and a push is stored exactly while there is room.
#[kani::proof]
#[kani::unwind(6)]
fn the_queue_stores_exactly_while_there_is_room_and_keeps_its_capacity() {
    let capacity: usize = kani::any_where(|capacity: &usize| *capacity <= 3);
    let mut queue: BoundedQueue<u8> = BoundedQueue::new(capacity);
    let mut accepted = 0usize;

    for item in 0..4u8 {
        let stored = queue.push(item);

        assert_eq!(
            stored,
            usize::from(item) < capacity,
            "a push is stored exactly while there is room"
        );
        accepted += usize::from(stored);
        assert_eq!(
            queue.len() + queue.remaining(),
            capacity,
            "the items and the free slots add up to the capacity"
        );
        assert_eq!(queue.len(), accepted, "only a stored push adds an item");
    }

    assert_eq!(
        queue.is_empty(),
        accepted == 0,
        "the queue is empty exactly when nothing was accepted"
    );
    kani::cover!(capacity == 0, "a zero capacity rejects every push");
    kani::cover!(accepted == 3, "a full queue rejects the newest");
}
