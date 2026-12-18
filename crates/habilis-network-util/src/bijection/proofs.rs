//! Kani proofs of the pairing of two keys, for every write.

use crate::bijection::Bijection;
use crate::table::vec_table::VecTable;

/// The pairing of the proof: three entries at most on each side, small keys.
type Pairs = Bijection<u8, u8, VecTable<u8, u8>, VecTable<u8, u8>>;

/// A key of the proof.
fn key() -> u8 {
    kani::any_where(|key: &u8| *key < 3)
}

/// Whether the two sides of `pairs` are the inverse of each other over the keys 0..3.
fn is_inverse(pairs: &Pairs) -> bool {
    (0..3u8).all(|left| match pairs.right_of(&left) {
        Some(right) => pairs.left_of(&right) == Some(left),
        None => true,
    }) && (0..3u8).all(|right| match pairs.left_of(&right) {
        Some(left) => pairs.right_of(&left) == Some(right),
        None => true,
    })
}

/// A pairing from a few writes: it holds the invariant that the proofs assume and take a step from.
fn some_pairs() -> Pairs {
    let mut pairs = Pairs::default();
    if kani::any() {
        pairs.pair(key(), key());
    }
    if kani::any() {
        pairs.pair(key(), key());
    }
    pairs
}

/// A new pair replaces the old pair of either of its keys and leaves the two sides the inverse of each other,
/// so no half of a pair stays behind.
#[kani::proof]
#[kani::unwind(5)]
fn a_new_pair_leaves_the_two_sides_the_inverse_of_each_other() {
    let mut pairs = some_pairs();
    kani::assume(is_inverse(&pairs));
    let (left, right) = (key(), key());

    pairs.pair(left, right);

    assert!(
        is_inverse(&pairs),
        "the two sides are the inverse of each other"
    );
    assert_eq!(
        pairs.right_of(&left),
        Some(right),
        "the left key has its new partner"
    );
    assert_eq!(
        pairs.left_of(&right),
        Some(left),
        "the right key has its new partner"
    );
    kani::cover!(true, "a pair is written");
}

/// A forget of either key, and a retain, leave the two sides the inverse of each other, and a forgotten key has no
/// partner.
#[kani::proof]
#[kani::unwind(5)]
fn a_forget_or_a_retain_leaves_the_two_sides_the_inverse_of_each_other() {
    let mut pairs = some_pairs();
    kani::assume(is_inverse(&pairs));
    let (left, right) = (key(), key());
    let refused = key();
    let before = pairs.right_of(&left);

    pairs.forget_left(&left);
    assert!(
        is_inverse(&pairs),
        "a forget of a left key keeps the inverse"
    );
    assert_eq!(
        pairs.right_of(&left),
        None,
        "a forgotten left key has no partner"
    );
    pairs.forget_right(&right);
    assert!(
        is_inverse(&pairs),
        "a forget of a right key keeps the inverse"
    );
    assert_eq!(
        pairs.left_of(&right),
        None,
        "a forgotten right key has no partner"
    );
    pairs.retain_left(|kept| *kept != refused);
    assert!(is_inverse(&pairs), "a retain keeps the inverse");
    assert_eq!(
        pairs.right_of(&refused),
        None,
        "a refused key has no partner"
    );
    kani::cover!(before.is_some(), "a forget of a key that had a partner");
}
