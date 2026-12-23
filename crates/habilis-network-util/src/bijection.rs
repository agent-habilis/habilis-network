//! Two keys that name each other: a left key has one right key, and a right key has one left key.
//!
//! The two maps of such a pairing are kept in step by every write, so the question "who holds this right key" is a
//! lookup and not a scan, and one write cannot leave a half of a pair behind.

use std::collections::HashMap;
use std::marker::PhantomData;

use crate::table::Table;

/// A pairing of left keys with right keys, each side with at most one partner. A new pair replaces the old pair of
/// either of its keys.
///
/// # Examples
///
/// A key takes the pair of the key that it displaces.
///
/// ```
/// use habilis_network_util::bijection::Bijection;
///
/// let mut pairs: Bijection<u8, u8> = Bijection::default();
/// pairs.pair(1, 10);
/// pairs.pair(2, 10);
/// assert_eq!(pairs.right_of(&1), None);
/// assert_eq!(pairs.left_of(&10), Some(2));
/// ```
#[derive(Debug, Clone)]
pub struct Bijection<Left, Right, ToRight = HashMap<Left, Right>, ToLeft = HashMap<Right, Left>> {
    to_right: ToRight,
    to_left: ToLeft,
    keys: PhantomData<(Left, Right)>,
}

impl<Left, Right, ToRight: Default, ToLeft: Default> Default
    for Bijection<Left, Right, ToRight, ToLeft>
{
    fn default() -> Self {
        Self {
            to_right: ToRight::default(),
            to_left: ToLeft::default(),
            keys: PhantomData,
        }
    }
}

impl<Left, Right, ToRight, ToLeft> Bijection<Left, Right, ToRight, ToLeft>
where
    Left: Copy + PartialEq,
    Right: Copy + PartialEq,
    ToRight: Table<Left, Right>,
    ToLeft: Table<Right, Left>,
{
    /// The right key of `left`.
    #[must_use]
    pub fn right_of(&self, left: &Left) -> Option<Right> {
        self.to_right.get(left).copied()
    }

    /// The left key of `right`.
    #[must_use]
    pub fn left_of(&self, right: &Right) -> Option<Left> {
        self.to_left.get(right).copied()
    }

    /// The right keys that have a partner, in no order.
    pub fn rights(&self) -> impl Iterator<Item = Right> {
        self.to_left.iter().map(|(right, _)| *right)
    }

    /// Pairs `left` with `right`, in place of the old pair of either: the left key that held `right` loses it, and the
    /// right key that `left` held loses its partner.
    pub fn pair(&mut self, left: Left, right: Right) {
        if let Some(displaced) = self.to_left.insert(right, left)
            && displaced != left
        {
            self.to_right.remove(&displaced);
        }
        if let Some(previous) = self.to_right.insert(left, right)
            && previous != right
        {
            self.to_left.remove(&previous);
        }
    }

    /// Drops the pair of `left`.
    pub fn forget_left(&mut self, left: &Left) {
        if let Some(right) = self.to_right.remove(left) {
            self.to_left.remove(&right);
        }
    }

    /// Drops the pair of `right`.
    pub fn forget_right(&mut self, right: &Right) {
        if let Some(left) = self.to_left.remove(right) {
            self.to_right.remove(&left);
        }
    }

    /// Drops the pair of each left key that `keep` refuses.
    pub fn retain_left(&mut self, keep: impl Fn(&Left) -> bool) {
        self.to_right.retain(|left, _| keep(left));
        self.to_left.retain(|_, left| keep(left));
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::Bijection;

    /// Pairing a pair that already holds changes nothing, and the right keys are those that have a partner.
    #[test]
    fn pairing_the_same_pair_again_keeps_both_sides() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pairs: Bijection<u8, u8> = Bijection::default();
        pairs.pair(1, 10);
        pairs.pair(1, 10);
        assert_eq!(
            pairs.right_of(&1),
            Some(10),
            "the left key keeps its partner"
        );
        assert_eq!(
            pairs.left_of(&10),
            Some(1),
            "the right key keeps its partner"
        );
        let rights: Vec<u8> = pairs.rights().collect();
        assert_eq!(rights, [10], "the right keys are those that have a partner");
    }

    /// A new pair displaces the old pair of either key, on both sides.
    #[test]
    fn a_new_pair_displaces_the_old_pair_of_either_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut pairs: Bijection<u8, u8> = Bijection::default();
        pairs.pair(1, 10);
        pairs.pair(2, 10);
        assert_eq!(
            pairs.right_of(&1),
            None,
            "the left key that held 10 loses it"
        );
        assert_eq!(
            pairs.left_of(&10),
            Some(2),
            "10 belongs to the new left key"
        );
        pairs.pair(2, 20);
        assert_eq!(
            pairs.left_of(&10),
            None,
            "the right key that 2 held loses its partner"
        );
        assert_eq!(pairs.right_of(&2), Some(20), "2 holds its new partner");
    }
}
