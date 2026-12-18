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
