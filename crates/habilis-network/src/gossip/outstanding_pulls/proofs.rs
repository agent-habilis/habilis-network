//! Kani proofs of the table of pulls, on `u8` holders and keys, a `u8` clock and tables on small vectors.

use crate::gossip::outstanding_pulls::{OutstandingPulls, PullLimits};
use crate::util::table::Table;
use crate::util::table::vec_table::VecTable;

/// The time to live of a pull in the proofs' clock.
const LIVE_FOR: u8 = 2;

type Pulls = OutstandingPulls<u8, u8, u8, VecTable<(u8, u8), u8>, VecTable<u8, usize>>;

/// Whether a pull asked at `asked` has expired at `now`.
fn expired(asked: u8, now: u8) -> bool {
    now.saturating_sub(asked) >= LIVE_FOR
}

/// The most pulls in all, in the proofs.
const IN_ALL: usize = 2;

/// The keys of the proofs: two for each holder.
const KEYS: u8 = 2;

/// How many pulls of `holder` the table holds, counted on the pulls themselves.
fn pulls_of(pulls: &Pulls, holder: u8) -> usize {
    let mut count = 0;
    for key in 0..KEYS {
        if pulls.pulls.contains_key(&(holder, key)) {
            count += 1;
        }
    }
    count
}

/// The count of open pulls that the table keeps for `holder`.
fn open_of(pulls: &Pulls, holder: u8) -> usize {
    pulls.open.get(&holder).copied().unwrap_or(0)
}

/// A symbolic table that keeps its invariant: any set of pulls of two holders on two keys, each with a stamp, and the open
/// count of each holder as the number of its pulls (no entry for a holder with none).
fn any_table() -> (Pulls, u8) {
    let mut pulls = Pulls::default();
    let mut newest: u8 = 0;
    for holder in 0..2_u8 {
        let mut count = 0;
        for key in 0..KEYS {
            let present: bool = kani::any();
            if present {
                kani::assume(pulls.pulls.len() < IN_ALL);
                let stamp: u8 = kani::any();
                kani::assume(stamp < 4);
                newest = newest.max(stamp);
                pulls.pulls.insert((holder, key), stamp);
                count += 1;
            }
        }
        if count > 0 {
            pulls.open.insert(holder, count);
        }
    }
    (pulls, newest)
}

/// From any table that keeps the invariant, one register, take or expire keeps it: the open count of each holder is
/// the number of its pulls, no holder with no open pull has an entry for its count, and the table holds no more
/// than its total cap. The step is one of the three, with any key, cap and moment (one step of an induction on the
/// life of the table).
#[kani::proof]
#[kani::unwind(5)]
fn one_step_keeps_the_open_count_of_each_holder_equal_to_its_pulls() {
    let (mut pulls, newest) = any_table();
    let advance: u8 = kani::any();
    kani::assume(advance < 4);
    let now = newest.saturating_add(advance);
    let step: u8 = kani::any();
    let holder: u8 = kani::any();
    let key: u8 = kani::any();
    kani::assume(holder < 2 && key < KEYS);
    let cap: usize = kani::any();
    kani::assume(cap <= 2);
    let before = pulls.pulls.len();

    match step % 3 {
        0 => {
            let recorded = pulls.register_with(
                (holder, key),
                now,
                PullLimits {
                    per_holder: cap,
                    in_all: IN_ALL,
                },
                |asked| expired(*asked, now),
            );
            if recorded {
                assert!(
                    open_of(&pulls, holder) <= cap,
                    "a pull was recorded past the cap of its holder"
                );
            }
            kani::cover!(recorded && before > 0, "a pull recorded beside another");
            kani::cover!(
                !recorded && before == IN_ALL,
                "a pull refused at the total cap"
            );
            kani::cover!(
                !recorded && open_of(&pulls, holder) >= cap && cap > 0,
                "a pull refused at the cap of its holder"
            );
        }
        1 => {
            let taken = pulls.take_with((holder, key), |asked| expired(*asked, now));
            kani::cover!(taken, "a pull taken before it expired");
        }
        _ => {
            pulls.expire_with(|asked| expired(*asked, now));
            kani::cover!(pulls.pulls.len() < before, "a pull that expired");
        }
    }

    for each in 0..2_u8 {
        assert_eq!(
            open_of(&pulls, each),
            pulls_of(&pulls, each),
            "the open count of a holder is the number of its pulls"
        );
        assert!(
            pulls.open.get(&each).is_none_or(|count| *count > 0),
            "a holder with no open pull has no entry for its count"
        );
    }
    assert!(
        pulls.pulls.len() <= IN_ALL,
        "a step never takes the table over its total cap"
    );
}
