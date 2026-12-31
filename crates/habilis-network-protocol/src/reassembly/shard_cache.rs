//! The sender-side re-serve source for big outbound groups.

use std::collections::VecDeque;
use std::ops::RangeInclusive;

use habilis_network_util::consts::{
    REASSEMBLY_ASK_MAX_RANGES, REASSEMBLY_ASK_MAX_SHARDS, SHARD_CACHE_BUDGET_BYTES,
};

use crate::ShardGroup;
use crate::messages::WireFrame;

/// The sender-side re-serve source for big outbound groups: their
/// serialized, signed shard frames, kept so a receiver's `shard/repair`
/// request can be answered. No log keeps the shards of a big group, so without
/// this cache a lost gossip frame would make the whole body unrecoverable.
/// Broadcast and private groups have a place each, with a byte budget of its own, so neither evicts
/// the other. A place evicts whole groups, the oldest first.
///
/// # Examples
///
/// It keeps the frames of recent groups for repair. It takes a `ShardGroup`, which is in the private shard module, so this is not compiled.
///
/// ```ignore
/// let mut cache = ShardCache::default();
/// cache.insert(group, CacheReach::Broadcast, frames);
/// ```
#[derive(Debug, Default)]
pub struct ShardCache {
    broadcast: Place,
    private: Place,
}

/// Who the frames of a cached group are for.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::reassembly::CacheReach;
///
/// assert_ne!(CacheReach::Broadcast, CacheReach::Private);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CacheReach {
    /// The group was sent to every member.
    Broadcast,
    /// The group was sent to one member.
    Private,
}

/// The groups of one reach, oldest first.
#[derive(Debug, Default)]
struct Place {
    groups: VecDeque<CachedGroup>,
    bytes: usize,
}

#[derive(Debug)]
struct CachedGroup {
    group: ShardGroup,
    frames: Vec<WireFrame>,
    /// The wire bytes of `frames`, as they were charged.
    bytes: usize,
}

/// How many of the oldest groups to evict so that the cache is within `budget`, or holds one group.
/// `group_bytes` lists the bytes of each of the `groups` groups, oldest first, and `total` is their
/// sum.
fn evicted_count(
    group_bytes: impl Iterator<Item = usize>,
    groups: usize,
    total: usize,
    budget: usize,
) -> usize {
    let mut remaining_bytes = total;
    let mut evicted = 0;
    for bytes in group_bytes {
        if groups - evicted <= 1 || remaining_bytes <= budget {
            break;
        }
        remaining_bytes = remaining_bytes.saturating_sub(bytes);
        evicted += 1;
    }
    evicted
}

impl Place {
    fn insert(&mut self, group: ShardGroup, frames: Vec<WireFrame>) {
        let added: usize = frames.iter().map(WireFrame::len).sum();
        self.bytes += added;
        self.groups.push_back(CachedGroup {
            group,
            frames,
            bytes: added,
        });
        let evicted = evicted_count(
            self.groups.iter().map(|cached| cached.bytes),
            self.groups.len(),
            self.bytes,
            SHARD_CACHE_BUDGET_BYTES,
        );
        for cached in self.groups.drain(..evicted) {
            self.bytes = self.bytes.saturating_sub(cached.bytes);
        }
    }

    fn find(&self, group: &ShardGroup) -> Option<&CachedGroup> {
        self.groups.iter().find(|entry| entry.group == *group)
    }
}

impl ShardCache {
    /// The groups that the cache holds, and the wire bytes of their frames.
    #[must_use]
    pub fn size(&self) -> (usize, usize) {
        (
            self.broadcast.groups.len() + self.private.groups.len(),
            self.broadcast.bytes + self.private.bytes,
        )
    }

    /// Cache one just-sent group's frames (indexed by shard `idx`), evicting
    /// the oldest groups of the same reach past the byte budget. The newest group always stays.
    pub fn insert(&mut self, group: ShardGroup, reach: CacheReach, frames: Vec<WireFrame>) {
        let place = match reach {
            CacheReach::Broadcast => &mut self.broadcast,
            CacheReach::Private => &mut self.private,
        };
        place.insert(group, frames);
    }

    /// Drops a broadcast group before the budget does, and says whether the cache held it.
    pub fn drop_broadcast(&mut self, group: &ShardGroup) -> bool {
        let place = &mut self.broadcast;
        let Some(at) = place.groups.iter().position(|entry| entry.group == *group) else {
            return false;
        };
        let dropped = place.groups.remove(at);
        place.bytes = place
            .bytes
            .saturating_sub(dropped.map_or(0, |cached| cached.bytes));
        true
    }

    /// The cached frames for `group` in `ranges` of shard indexes, in the order that they are named.
    /// It reads [`REASSEMBLY_ASK_MAX_RANGES`] ranges and [`REASSEMBLY_ASK_MAX_SHARDS`] indexes at
    /// most, whatever a peer asks for. An index that the group does not have gives nothing, and
    /// nothing comes of an evicted group.
    pub fn frames<'a>(
        &'a self,
        group: &ShardGroup,
        ranges: &'a [RangeInclusive<u32>],
    ) -> impl Iterator<Item = WireFrame> + 'a {
        let held = self
            .broadcast
            .find(group)
            .or_else(|| self.private.find(group));
        held.into_iter().flat_map(move |cached| {
            let asked = ranges.iter().take(REASSEMBLY_ASK_MAX_RANGES);
            let indexes = asked.flat_map(Clone::clone);
            indexes
                .take(REASSEMBLY_ASK_MAX_SHARDS as usize)
                .filter_map(|index| cached.frames.get(index as usize).cloned())
        })
    }
}

#[cfg(kani)]
mod proofs;
