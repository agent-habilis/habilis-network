//! Kani proofs of the rules of one shard and one group.

use std::time::Duration;

use habilis_network_util::consts::{
    REASSEMBLY_GROUP_MAX_BYTES, REASSEMBLY_MAX_GROUP_LIFETIME, REASSEMBLY_REPAIR_IDLE,
    REASSEMBLY_STALE,
};

use crate::reassembly::group_rules::{self, GroupFacts, GroupFate, ShardFacts, ShardStep};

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

/// A repair is due only after an idle window, and one just asked is not due again before a window has passed.
#[kani::proof]
fn a_repair_is_asked_once_for_each_idle_window() {
    let idle_secs: u64 = kani::any();
    let ago_secs: u64 = kani::any();
    let asked: bool = kani::any();
    kani::assume(idle_secs <= 1 << 40 && ago_secs <= 1 << 40);
    let idle = Duration::from_secs(idle_secs);
    let since_last = asked.then_some(Duration::from_secs(ago_secs));

    let due = group_rules::repair_due(idle, since_last);

    if due {
        assert!(
            idle >= REASSEMBLY_REPAIR_IDLE,
            "a repair is due before the idle window"
        );
        assert!(
            since_last.is_none_or(|ago| ago >= REASSEMBLY_REPAIR_IDLE),
            "a repair is due twice inside one window"
        );
    }
    let at_once = group_rules::repair_due(idle, Some(Duration::ZERO));
    assert!(!at_once, "a repair that was just asked is due again");
    kani::cover!(due && !asked, "a first repair");
    kani::cover!(due && asked, "a repair after a window");
    kani::cover!(
        !due && asked && idle >= REASSEMBLY_REPAIR_IDLE,
        "a repair held back"
    );
}
