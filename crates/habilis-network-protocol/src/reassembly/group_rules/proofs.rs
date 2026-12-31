//! Kani proofs of the rules of one shard and one group.

use std::time::Duration;

use habilis_network_util::consts::{
    REASSEMBLY_ASK_IDLE, REASSEMBLY_ASK_MAX_SHARDS, REASSEMBLY_ASK_MAX_WAIT,
    REASSEMBLY_GROUP_MAX_BYTES, REASSEMBLY_MAX_GROUP_LIFETIME, REASSEMBLY_STALE,
};

use crate::reassembly::group_rules::{
    self, AskState, GroupFacts, GroupFate, ShardFacts, ShardStep,
};

/// A shard that contradicts its group, or that fills a slot that is filled, is dropped and never admitted, so it never
/// changes the group or refreshes it; a shard of a group that it would push past the byte cap evicts the group and is not
/// admitted; every other shard goes on, and a shard with no group goes on.
#[kani::proof]
fn a_contradicting_or_repeated_shard_is_dropped_and_only_a_fitting_one_is_admitted() {
    let group_total: u32 = kani::any();
    let shard_total: u32 = kani::any();
    let group_kind: u8 = kani::any();
    let shard_kind: u8 = kani::any();
    let bytes: usize = kani::any();
    let charge: usize = kani::any();
    let slot_filled: bool = kani::any();
    let has_group: bool = kani::any();
    let group = has_group.then_some(GroupFacts {
        total: group_total,
        kind: &group_kind,
        bytes,
    });
    let shard = ShardFacts {
        total: shard_total,
        kind: &shard_kind,
        charge,
    };

    let step = group_rules::shard_step(group, &shard, slot_filled);

    if !has_group {
        assert!(step == ShardStep::Admit, "a shard with no group goes on");
    } else if group_total != shard_total || group_kind != shard_kind || slot_filled {
        assert!(
            step == ShardStep::Drop,
            "a contradicting or repeated shard is not dropped"
        );
    } else if bytes.saturating_add(charge) > REASSEMBLY_GROUP_MAX_BYTES {
        assert!(
            step == ShardStep::EvictGroup,
            "a shard past the byte cap does not evict its group"
        );
    } else {
        assert!(step == ShardStep::Admit, "a fitting shard is not admitted");
    }
    kani::cover!(step == ShardStep::Drop && slot_filled, "a repeated shard");
    kani::cover!(step == ShardStep::EvictGroup, "a group past its cap");
    kani::cover!(
        has_group && step == ShardStep::Admit,
        "a shard of a group admitted"
    );
}

/// A group is kept exactly when it is under the stale window and under the lifetime ceiling: a trickle that is never
/// idle long still dies at the ceiling.
#[kani::proof]
fn a_group_is_kept_only_under_the_stale_window_and_the_lifetime_ceiling() {
    let idle_secs: u64 = kani::any();
    let age_secs: u64 = kani::any();
    kani::assume(idle_secs <= 1 << 40 && age_secs <= 1 << 40);
    let idle = Duration::from_secs(idle_secs);
    let age = Duration::from_secs(age_secs);

    let fate = group_rules::group_fate(idle, age);

    assert!(
        (fate == GroupFate::Keep)
            == (idle < REASSEMBLY_STALE && age < REASSEMBLY_MAX_GROUP_LIFETIME),
        "a group is kept past a window"
    );
    if idle < REASSEMBLY_STALE && age >= REASSEMBLY_MAX_GROUP_LIFETIME {
        assert!(
            fate == GroupFate::Expired,
            "a trickling group is not expired"
        );
    }
    kani::cover!(fate == GroupFate::Keep, "a group kept");
    kani::cover!(fate == GroupFate::Stale, "a stale group");
    kani::cover!(
        fate == GroupFate::Expired,
        "a trickling group at the ceiling"
    );
}

/// An ask is due at once exactly when 3/4 of the asked burst came; else it waits the idle time at
/// least and the longest wait at most, and only an ask that brought nothing waits longer than the
/// idle time.
#[kani::proof]
#[kani::unwind(34)]
fn an_ask_waits_between_the_idle_time_and_the_longest_wait_unless_the_burst_came() {
    let size: u32 = kani::any();
    let came: u32 = kani::any();
    let gained: bool = kani::any();
    let silent: u32 = kani::any();

    let delay = group_rules::ask_delay(AskState::Asked {
        size,
        came,
        gained,
        silent,
    });

    let most_came = size > 0 && u64::from(came) * 4 >= u64::from(size) * 3;
    assert!(
        (delay == Duration::ZERO) == most_came,
        "only a burst that mostly came is followed at once"
    );
    if !most_came {
        assert!(
            delay >= REASSEMBLY_ASK_IDLE && delay <= REASSEMBLY_ASK_MAX_WAIT,
            "a wait outside its bounds"
        );
        if gained {
            assert!(
                delay == REASSEMBLY_ASK_IDLE,
                "a group that gains is not backed off"
            );
        }
    }
    kani::cover!(most_came, "a next burst");
    kani::cover!(size == 0 && !most_came, "an ask that named nothing");
    kani::cover!(delay == REASSEMBLY_ASK_MAX_WAIT, "the longest wait");
    kani::cover!(!most_came && gained, "a burst that came in part");
}

/// A group that was not asked for waits the idle time.
#[kani::proof]
fn a_first_ask_waits_the_idle_time() {
    let delay = group_rules::ask_delay(AskState::NotAsked);
    assert!(
        delay == REASSEMBLY_ASK_IDLE,
        "a first ask that does not wait the idle time"
    );
    kani::cover!(delay == REASSEMBLY_ASK_IDLE, "a first ask");
}

/// A group is behind exactly when the indexes up to its highest one that it lacks are more than one
/// ask holds.
#[kani::proof]
fn a_group_is_behind_when_it_lacks_more_than_one_ask_below_its_highest() {
    let held: u32 = kani::any();
    let highest: u32 = kani::any_where(|highest: &u32| *highest < u32::MAX);
    kani::assume(held <= highest + 1);

    let behind = group_rules::holes_behind(held, highest);

    assert!(
        behind == (highest + 1 - held > REASSEMBLY_ASK_MAX_SHARDS),
        "a group is behind by another count of holes"
    );
    kani::cover!(behind, "a group with many holes");
    kani::cover!(!behind && held > 0, "a group with few holes");
}
