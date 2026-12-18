//! The rules that decide the fate of one shard and of one partial group, apart from the maps that hold them.

use std::time::Duration;

use habilis_network_util::consts::{
    REASSEMBLY_GROUP_MAX_BYTES, REASSEMBLY_MAX_GROUP_LIFETIME, REASSEMBLY_REPAIR_IDLE,
    REASSEMBLY_STALE,
};

/// What a buffered group says of itself, for the check of a new shard against it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GroupFacts<'kind, Kind> {
    /// The total that the first shard pinned.
    pub(super) total: u32,
    /// The kind that the first shard pinned.
    pub(super) kind: &'kind Kind,
    /// The bytes that the group is charged.
    pub(super) bytes: usize,
}

/// What a shard says of itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShardFacts<'kind, Kind> {
    /// The total that the shard names.
    pub(super) total: u32,
    /// The kind of the shard.
    pub(super) kind: &'kind Kind,
    /// The bytes that the shard is charged.
    pub(super) charge: usize,
}

/// What the store does with a shard, before the budgets of the author and of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShardStep {
    /// The shard is refused and the group stays as it was: it contradicts the group, or its slot is filled already.
    /// A duplicate is no progress, so it never refreshes the group.
    Drop,
    /// The shard would take the group past its byte cap: the shard is refused and the whole group goes.
    EvictGroup,
    /// The shard goes on to the budgets.
    Admit,
}

/// The step of one shard against the group of its key, if the store holds one. `slot_filled` says whether the slot of
/// the shard is filled in that group. A signer that contradicts the header of its own group (another total or kind) is a
/// crafted stream, so its shard is refused and the group is kept.
pub(super) fn shard_step<Kind: PartialEq>(
    group: Option<GroupFacts<'_, Kind>>,
    shard: &ShardFacts<'_, Kind>,
    slot_filled: bool,
) -> ShardStep {
    let Some(group) = group else {
        return ShardStep::Admit;
    };
    if group.total != shard.total || *group.kind != *shard.kind || slot_filled {
        return ShardStep::Drop;
    }
    if group.bytes.saturating_add(shard.charge) > REASSEMBLY_GROUP_MAX_BYTES {
        return ShardStep::EvictGroup;
    }
    ShardStep::Admit
}

/// What the sweep does with a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GroupFate {
    /// The group stays.
    Keep,
    /// The group made no progress for the stale window.
    Stale,
    /// The group is older than the lifetime ceiling, whatever its progress: a trickle of one shard for each idle window
    /// must not pin its bytes for ever.
    Expired,
}

/// The fate of a group that made no progress for `idle` and was born `age` ago.
pub(super) fn group_fate(idle: Duration, age: Duration) -> GroupFate {
    if idle >= REASSEMBLY_STALE {
        GroupFate::Stale
    } else if age >= REASSEMBLY_MAX_GROUP_LIFETIME {
        GroupFate::Expired
    } else {
        GroupFate::Keep
    }
}

/// Whether a group that made no progress for `idle` asks its author for the missing shards, when it asked `since_last`
/// ago (`None` if it never did): at most once for each idle window.
pub(super) fn repair_due(idle: Duration, since_last: Option<Duration>) -> bool {
    idle >= REASSEMBLY_REPAIR_IDLE && since_last.is_none_or(|ago| ago >= REASSEMBLY_REPAIR_IDLE)
}

#[cfg(kani)]
mod proofs;
