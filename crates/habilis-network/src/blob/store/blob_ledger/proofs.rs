//! Kani proofs of the blob ledger, for every registration, claim and budget.

use crate::blob::store::blob_ledger::{BlobLedger, Entries, Spooled, StoreBudget};

/// A blob of the proof: its size and its order.
#[derive(Clone, Copy)]
struct Blob {
    size: u64,
    seq: u64,
}

impl Spooled for Blob {
    fn size(&self) -> u64 {
        self.size
    }

    fn seq(&self) -> u64 {
        self.seq
    }

    fn set_seq(&mut self, seq: u64) {
        self.seq = seq;
    }
}

/// Three places, each empty or holding a blob; the proof needs no heap and no hash map.
struct ThreeSlots {
    held: [Option<Blob>; 3],
}

impl Entries for ThreeSlots {
    type Key = usize;
    type Entry = Blob;

    fn get_mut(&mut self, key: &usize) -> Option<&mut Blob> {
        self.held[*key].as_mut()
    }

    fn insert(&mut self, key: usize, entry: Blob) -> Option<Blob> {
        self.held[key].replace(entry)
    }

    fn remove(&mut self, key: &usize) -> Option<Blob> {
        self.held[*key].take()
    }

    fn len(&self) -> usize {
        self.held.iter().filter(|slot| slot.is_some()).count()
    }

    fn orders(&self) -> impl Iterator<Item = (usize, u64)> {
        self.held
            .iter()
            .enumerate()
            .filter_map(|(key, slot)| slot.map(|blob| (key, blob.seq)))
    }
}

/// The bytes of a blob or a budget of the proof: below 2^10, so no sum overflows.
fn bytes() -> u64 {
    kani::any_where(|count: &u64| *count < 1 << 10)
}

/// A blob slot: empty, or a blob with an order below `next_seq`.
fn slot(next_seq: u64) -> Option<Blob> {
    if kani::any() {
        Some(Blob {
            size: bytes(),
            seq: kani::any_where(|seq: &u64| *seq < next_seq),
        })
    } else {
        None
    }
}

/// A ledger of three places in a state that its operations keep: the total is the sum of the sizes, and the
/// orders are distinct and below the next one.
fn ledger() -> BlobLedger<ThreeSlots> {
    let next_seq: u64 = kani::any_where(|seq: &u64| *seq < 1 << 10);
    let held = [slot(next_seq), slot(next_seq), slot(next_seq)];
    let seqs: [Option<u64>; 3] = [
        held[0].map(|blob| blob.seq),
        held[1].map(|blob| blob.seq),
        held[2].map(|blob| blob.seq),
    ];
    kani::assume(seqs[0].is_none() || seqs[0] != seqs[1]);
    kani::assume(seqs[0].is_none() || seqs[0] != seqs[2]);
    kani::assume(seqs[1].is_none() || seqs[1] != seqs[2]);
    let total_bytes = sum(&held);
    BlobLedger {
        entries: ThreeSlots { held },
        total_bytes,
        next_seq,
    }
}

/// The bytes that the blobs of `held` have together.
fn sum(held: &[Option<Blob>; 3]) -> u64 {
    let size = |slot: &Option<Blob>| slot.map_or(0, |blob| blob.size);
    size(&held[0]) + size(&held[1]) + size(&held[2])
}

/// A registration fits the store to its budget, removes the oldest blobs first and never the blob it
/// registered, and keeps the total the sum of the sizes. One step of an induction: the invariants hold before
/// the step and after it. The blob is at most the byte budget, as `MAX_BLOB_BYTES` is at most the store budget.
#[kani::proof]
#[kani::unwind(5)]
fn a_registration_fits_the_budget_and_keeps_the_blob_it_registered() {
    let mut ledger = ledger();
    let budget = StoreBudget {
        bytes: bytes(),
        entries: kani::any_where(|count: &usize| (1..=3).contains(count)),
    };
    let key: usize = kani::any_where(|at: &usize| *at < 3);
    kani::assume(ledger.entries.held[key].is_none());
    let size: u64 = kani::any_where(|count: &u64| *count <= budget.bytes);
    let before = ledger.entries.held;

    let evicted = ledger.register(key, Blob { size, seq: 0 }, budget);

    assert_eq!(
        ledger.total_bytes,
        sum(&ledger.entries.held),
        "the total is the sum of the sizes after a registration"
    );
    assert!(
        ledger.total_bytes <= budget.bytes,
        "the byte budget holds after a registration"
    );
    assert!(
        ledger.entries.len() <= budget.entries,
        "the entry budget holds after a registration"
    );
    assert!(
        ledger.entries.held[key].is_some(),
        "the blob that was just registered is never the one evicted"
    );
    let registered = ledger.entries.held[key].expect("the registered blob is kept");
    for other in 0..3 {
        let Some(gone) = before[other].filter(|_| ledger.entries.held[other].is_none()) else {
            continue;
        };
        assert!(
            gone.seq < registered.seq,
            "a removed blob is older than the one that was just registered"
        );
        for kept in 0..3 {
            if let Some(blob) = ledger.entries.held[kept] {
                assert!(
                    gone.seq < blob.seq,
                    "a removed blob is older than every blob that stays"
                );
            }
        }
    }
    kani::cover!(evicted.is_empty(), "a registration that fits");
    kani::cover!(
        evicted.len() == 1,
        "a registration that evicts the oldest blob"
    );
    kani::cover!(evicted.len() == 2, "a registration that evicts two blobs");
}

/// A claim makes the blob the newest, changes no other blob and no byte, and a claim of a blob that is not
/// stored gives nothing and changes nothing.
#[kani::proof]
fn a_claim_makes_the_blob_the_newest_and_changes_no_byte() {
    let mut ledger = ledger();
    let key: usize = kani::any_where(|at: &usize| *at < 3);
    let before = ledger.entries.held;
    let total = ledger.total_bytes;

    let claimed = ledger.touch(&key).is_some();

    assert_eq!(
        claimed,
        before[key].is_some(),
        "a blob is claimed exactly when it is stored"
    );
    assert_eq!(ledger.total_bytes, total, "a claim changes no byte");
    if let Some(now) = ledger.entries.held[key] {
        for other in 0..3 {
            if other != key {
                assert!(
                    ledger.entries.held[other].map(|blob| blob.seq)
                        == before[other].map(|blob| blob.seq),
                    "a claim changes the order of no other blob"
                );
                if let Some(blob) = ledger.entries.held[other] {
                    assert!(blob.seq < now.seq, "the claimed blob is the newest");
                }
            }
        }
    }
    kani::cover!(claimed, "a claim of a stored blob");
    kani::cover!(!claimed, "a claim of a blob that is not stored");
}

/// A removal takes the blob and its bytes out, with no underflow, and keeps the total the sum of the sizes.
#[kani::proof]
fn a_removal_keeps_the_total_the_sum_of_the_sizes() {
    let mut ledger = ledger();
    let key: usize = kani::any_where(|at: &usize| *at < 3);
    let had = ledger.entries.held[key];

    let removed = ledger.remove(&key);

    assert_eq!(
        ledger.total_bytes,
        sum(&ledger.entries.held),
        "the total is the sum of the sizes after a removal"
    );
    assert_eq!(
        removed.map(|blob| blob.size),
        had.map(|blob| blob.size),
        "a removal gives the blob that was stored"
    );
    kani::cover!(removed.is_some(), "a removal of a stored blob");
    kani::cover!(removed.is_none(), "a removal of a blob that is not stored");
}
