//! The rules that decide the fate of one shard and of one partial group, apart from the maps that hold them.

use std::time::Duration;

use habilis_network_util::consts::{
    REASSEMBLY_ASK_IDLE, REASSEMBLY_ASK_MAX_SHARDS, REASSEMBLY_ASK_MAX_WAIT,
    REASSEMBLY_GROUP_MAX_BYTES, REASSEMBLY_MAX_GROUP_LIFETIME, REASSEMBLY_STALE,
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

/// Whether a group that holds `held` shards, the highest of them at `highest`, lacks more below it
/// than one ask holds. Such a group does not wait to stop gaining: its asks are due from its birth
/// and from each ask, not from its last gain. An ask of it names only indexes below `highest`,
/// because the limit of an ask ends it first.
pub(super) fn holes_behind(held: u32, highest: u32) -> bool {
    highest.saturating_add(1).saturating_sub(held) > REASSEMBLY_ASK_MAX_SHARDS
}

/// What became of the last ask of a partial group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AskState {
    /// The group was not asked for yet.
    NotAsked,
    /// The group was asked for.
    Asked {
        /// The shards that the ask named.
        size: u32,
        /// How many of them came.
        came: u32,
        /// Whether the group gained any shard since the ask.
        gained: bool,
        /// The asks in a row before this one that brought no shard.
        silent: u32,
    },
}

/// How long after its last gain or its last ask, whichever is later, a group with gaps asks its
/// author for the missing shards. 3/4 of an asked burst is enough to ask for the next one at once.
/// An ask that brought nothing waits twice as long as the one before it.
pub(super) fn ask_delay(state: AskState) -> Duration {
    let AskState::Asked {
        size,
        came,
        gained,
        silent,
    } = state
    else {
        return REASSEMBLY_ASK_IDLE;
    };
    if size > 0 && u64::from(came) * 4 >= u64::from(size) * 3 {
        Duration::ZERO
    } else if gained {
        REASSEMBLY_ASK_IDLE
    } else {
        let doubled = 2u32.saturating_pow(silent);
        REASSEMBLY_ASK_IDLE
            .saturating_mul(doubled)
            .min(REASSEMBLY_ASK_MAX_WAIT)
    }
}

#[cfg(kani)]
mod proofs;
