//! Tests of the multipart reassembly.

use habilis_network_util::clock::Instant;
use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::time::Duration;

use super::group_rules::{self, AskState};
use super::{
    CacheReach, ReassemblyStore, RepairTicket, ShardIngest, escaped_char_len, probe_shard,
    shard_body_budget, slot_map, split_body,
};
use crate::messages::Verified;
use crate::{AppFrameParams, AuthorKey, MeshId, Message, MessageBody, Nickname, Shard, ShardGroup};
use habilis_network_property::{Property, collection};
use habilis_network_util::consts::{
    MAX_MESSAGE_SIZE, MAX_SHARD_TOTAL, REASSEMBLY_ASK_IDLE, REASSEMBLY_ASK_MAX_SHARDS,
    REASSEMBLY_AUTHOR_BUDGET_BYTES, REASSEMBLY_GROUP_MAX_BYTES, REASSEMBLY_STALE,
    REASSEMBLY_TOTAL_BUDGET_BYTES, SHARD_CACHE_BUDGET_BYTES,
};

use crate::messages;
fn group(uuid: &str) -> ShardGroup {
    ShardGroup::parse_uuid(uuid).expect("valid group")
}

fn group_a() -> ShardGroup {
    group("550e8400-e29b-41d4-a716-446655440000")
}

/// The key of the test author `name`: its bytes, zero-padded.
fn author_of(name: &str) -> AuthorKey {
    let mut bytes = [0u8; 32];
    bytes[..name.len()].copy_from_slice(name.as_bytes());
    AuthorKey::from(bytes)
}

/// A shard frame notionally signed by the author `name`.
fn shard_msg(body: &str, name: &str, shard: Shard) -> Verified {
    let mut message = Message::new_app(
        &MeshId::from("test"),
        &Nickname::from("author"),
        AppFrameParams {
            tag: crate::AppTag::try_new("app_msg").expect("a valid app tag"),
            to: None,
            corr: None,
            body: MessageBody::from(body),
        },
    );
    message.shard = Some(shard);
    Verified::fixture_unchecked(message, author_of(name))
}

fn ingest(store: &mut ReassemblyStore, message: &Verified, now: Instant) -> ShardIngest {
    store.ingest(message, now)
}

/// The ledger of the store is what its groups are charged, and no stored group is complete: for every author the bytes in the ledger are the sum
/// of the bytes of that author's groups, and the total is the sum of all of them.
fn assert_ledger_matches_groups(store: &ReassemblyStore) {
    let sum_of = |bytes: &HashMap<AuthorKey, usize>| {
        let total: usize = bytes.values().sum();
        total
    };
    let mut by_author: HashMap<AuthorKey, usize> = HashMap::new();
    for ((author, _), group) in &store.groups {
        *by_author.entry(*author).or_default() += group.bytes;
        assert!(
            group.lacks_a_shard(),
            "a group that is complete is never stored: ingest synthesizes it and frees its budget"
        );
    }
    assert_eq!(
        store.ledger.authors, by_author,
        "the ledger holds, for each author, what the groups of that author are charged"
    );
    assert_eq!(
        store.ledger.total,
        sum_of(&by_author),
        "the ledger total is what all the groups are charged"
    );
}

/// Every path that charges or releases bytes keeps the ledger equal to the groups: a shard that buffers, a group
/// that completes, a group that goes stale, and a group that a repeated shard leaves as it was.
#[test]
fn the_ledger_matches_the_groups_through_buffering_completion_and_the_stale_sweep() {
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let shard = |name: &str, uuid: &str, index: u32| {
        shard_msg(
            "part",
            name,
            Shard {
                group: group(uuid),
                index,
                total: 2,
            },
        )
    };
    let one = "00000000-0000-4000-8000-000000000001";
    let two = "00000000-0000-4000-8000-000000000002";

    ingest(&mut store, &shard("a", one, 0), start);
    ingest(&mut store, &shard("b", two, 0), start);
    assert_ledger_matches_groups(&store);
    ingest(&mut store, &shard("a", one, 0), start);
    assert_ledger_matches_groups(&store);

    assert!(
        matches!(
            ingest(&mut store, &shard("a", one, 1), start),
            ShardIngest::Complete(_)
        ),
        "the second shard completes the group"
    );
    assert_ledger_matches_groups(&store);

    assert_eq!(
        store
            .sweep_stale(start + REASSEMBLY_STALE + Duration::from_secs(1))
            .count(),
        1,
        "the group of b is stale"
    );
    assert_ledger_matches_groups(&store);
    assert_eq!(store.size(), (0, 0), "nothing is held or charged");
}

#[test]
fn isolates_by_author() {
    let _guard = ::habilis_network_test_tracing::init();
    // Two authors reuse the SAME group id. Each forms its own set; one
    // author's shard never fills another's slot, so a crafted cross-author
    // shard can't inject a slice into the victim's reassembled body.
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "alice-0",
                    "alice",
                    Shard {
                        group: group_a(),
                        index: 0,
                        total: 2
                    }
                ),
                now
            ),
            ShardIngest::Buffered
        ),
        "a shard from one author is kept apart from another author's"
    );
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "mallory-1",
                    "mallory",
                    Shard {
                        group: group_a(),
                        index: 1,
                        total: 2
                    }
                ),
                now
            ),
            ShardIngest::Buffered
        ),
        "mallory's same-group shard forms a separate set, never completes alice's"
    );
    // Alice's own second shard completes with alice's bodies only.
    let ShardIngest::Complete(logical) = ingest(
        &mut store,
        &shard_msg(
            "alice-1",
            "alice",
            Shard {
                group: group_a(),
                index: 1,
                total: 2,
            },
        ),
        now,
    ) else {
        panic!("alice's set completes");
    };
    assert_eq!(
        logical.body.as_str(),
        "alice-0alice-1",
        "the two alice shards reassemble in order"
    );
}

#[test]
fn slots_by_idx_not_arrival() {
    let _guard = ::habilis_network_test_tracing::init();
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    ingest(
        &mut store,
        &shard_msg(
            "b",
            "a",
            Shard {
                group: group_a(),
                index: 1,
                total: 3,
            },
        ),
        now,
    );
    ingest(
        &mut store,
        &shard_msg(
            "a",
            "a",
            Shard {
                group: group_a(),
                index: 0,
                total: 3,
            },
        ),
        now,
    );
    let ShardIngest::Complete(logical) = ingest(
        &mut store,
        &shard_msg(
            "c",
            "a",
            Shard {
                group: group_a(),
                index: 2,
                total: 3,
            },
        ),
        now,
    ) else {
        panic!("third shard completes the group");
    };
    assert_eq!(logical.body.as_str(), "abc", "slotted by idx, not arrival");
    assert_eq!(logical.id.as_str(), group_a().as_str(), "id is the group");
    assert!(logical.shard.is_none(), "the view carries no shard header");
}

#[test]
fn header_mismatch_is_dropped() {
    let _guard = ::habilis_network_test_tracing::init();
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    ingest(
        &mut store,
        &shard_msg(
            "x",
            "a",
            Shard {
                group: group_a(),
                index: 0,
                total: 3,
            },
        ),
        now,
    );
    // Same signer contradicting its own advertised total: crafted stream.
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "y",
                    "a",
                    Shard {
                        group: group_a(),
                        index: 1,
                        total: 4
                    }
                ),
                now
            ),
            ShardIngest::Dropped
        ),
        "a shard whose header mismatches is dropped"
    );
    // A different kind under the same group is equally crafted.
    let mut wrong_kind = shard_msg(
        "z",
        "a",
        Shard {
            group: group_a(),
            index: 1,
            total: 3,
        },
    )
    .into_message();
    wrong_kind.kind = crate::MessageKind::Presence {
        subtype: crate::PresenceSubtype::Joined,
    };
    let wrong_kind = Verified::fixture_unchecked(wrong_kind, author_of("a"));
    assert!(
        matches!(ingest(&mut store, &wrong_kind, now), ShardIngest::Dropped),
        "a shard of the wrong kind is dropped"
    );
}

#[test]
fn duplicate_idx_is_dropped_first_seen_wins() {
    let _guard = ::habilis_network_test_tracing::init();
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    ingest(
        &mut store,
        &shard_msg(
            "first",
            "a",
            Shard {
                group: group_a(),
                index: 0,
                total: 2,
            },
        ),
        now,
    );
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "second",
                    "a",
                    Shard {
                        group: group_a(),
                        index: 0,
                        total: 2
                    }
                ),
                now
            ),
            ShardIngest::Dropped
        ),
        "the first copy of a duplicate index wins"
    );
    let ShardIngest::Complete(logical) = ingest(
        &mut store,
        &shard_msg(
            "!",
            "a",
            Shard {
                group: group_a(),
                index: 1,
                total: 2,
            },
        ),
        now,
    ) else {
        panic!("completes");
    };
    assert_eq!(logical.body.as_str(), "first!", "first-seen wins per idx");
}

#[test]
fn group_budget_breach_drops_the_group() {
    let _guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::expect_warn(
        "habilis_network::gossip",
        "partial shard group exceeded its byte budget; dropped",
    );
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    let big = "x".repeat(REASSEMBLY_GROUP_MAX_BYTES / 2 + 1);
    ingest(
        &mut store,
        &shard_msg(
            &big,
            "a",
            Shard {
                group: group_a(),
                index: 0,
                total: 3,
            },
        ),
        now,
    );
    // The second shard pushes the group past its byte ceiling: the whole
    // group is dropped, and its budget released.
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    &big,
                    "a",
                    Shard {
                        group: group_a(),
                        index: 1,
                        total: 3
                    }
                ),
                now
            ),
            ShardIngest::Dropped
        ),
        "a group over the budget is dropped"
    );
    assert_eq!(store.ledger.total, 0, "dropped group released its budget");
    assert!(
        store.groups.is_empty(),
        "a dropped group leaves no groups behind"
    );
    assert_ledger_matches_groups(&store);
}

#[test]
fn author_budget_evicts_the_stalest_group() {
    let _guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::expect_warn(
        "habilis_network::gossip",
        "author reassembly budget breached; stalest partial group evicted",
    );
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    // Sized so two groups fit the author budget but three overflow it.
    let chunk = "x".repeat(REASSEMBLY_GROUP_MAX_BYTES / 2 + 64);
    // Two half-budget groups from one author fill its allowance...
    let stale = group("00000000-0000-4000-8000-000000000001");
    let fresh = group("00000000-0000-4000-8000-000000000002");
    ingest(
        &mut store,
        &shard_msg(
            &chunk,
            "a",
            Shard {
                group: stale.clone(),
                index: 0,
                total: 2,
            },
        ),
        start,
    );
    ingest(
        &mut store,
        &shard_msg(
            &chunk,
            "a",
            Shard {
                group: fresh.clone(),
                index: 0,
                total: 2,
            },
        ),
        start + Duration::from_secs(1),
    );
    // ...so a third group evicts the stalest (the first), not the freshest.
    let newcomer = group("00000000-0000-4000-8000-000000000003");
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    &chunk,
                    "a",
                    Shard {
                        group: newcomer.clone(),
                        index: 0,
                        total: 2
                    }
                ),
                start + Duration::from_secs(2)
            ),
            ShardIngest::Buffered
        ),
        "the author budget evicts the stalest group"
    );
    assert!(
        !store.groups.contains_key(&(author_of("a"), stale)),
        "stalest group evicted"
    );
    assert!(
        store.groups.contains_key(&(author_of("a"), fresh)),
        "the fresh group stays after the author budget eviction"
    );
    assert!(
        store.groups.contains_key(&(author_of("a"), newcomer)),
        "the newcomer group is kept after the author budget eviction"
    );
    assert_ledger_matches_groups(&store);
}

/// A shard that the total budget refuses changes nothing: the author's stalest group, which the author budget
/// would have evicted to make room, stays. Sized so that evicting the one small stale group makes the newcomer
/// fit the author budget, and the total budget is still short by a little.
#[test]
fn a_shard_the_total_budget_refuses_evicts_no_group() {
    let _guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::expect_warn(
        "habilis_network::gossip",
        "global reassembly budget breached; incoming shard group dropped",
    );
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let big = REASSEMBLY_GROUP_MAX_BYTES / 2;
    let uuid = |last: u32| group(&format!("00000000-0000-4000-8000-{last:012}"));
    let one_shard = |name: &str, body: &str, group: ShardGroup| {
        shard_msg(
            body,
            name,
            Shard {
                group,
                index: 0,
                total: 2,
            },
        )
    };
    let stale = uuid(1);
    let held = [
        ("a", 1, stale.clone()),
        ("a", big, uuid(2)),
        ("a", big - 2048, uuid(3)),
        ("b", big, uuid(4)),
        ("c", big, uuid(5)),
        ("d", big, uuid(6)),
    ];
    let mut second = 0;
    for (name, length, group) in held {
        let step = Duration::from_secs(second);
        second += 1;
        let body = "x".repeat(length);
        assert!(
            matches!(
                ingest(&mut store, &one_shard(name, &body, group), start + step),
                ShardIngest::Buffered
            ),
            "the setup shard at second {second} fits every budget"
        );
    }
    let before = store.size();

    let refused = ingest(
        &mut store,
        &one_shard("a", &"x".repeat(big), uuid(7)),
        start + Duration::from_secs(10),
    );

    assert!(
        matches!(refused, ShardIngest::Dropped),
        "the total budget refuses the newcomer"
    );
    assert!(
        store.groups.contains_key(&(author_of("a"), stale)),
        "a refused shard evicted the stalest group of its author"
    );
    assert_eq!(store.size(), before, "a refused shard changes nothing");
    assert_ledger_matches_groups(&store);
}

#[test]
fn global_budget_refuses_the_newcomer() {
    let _guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::expect_warn(
        "habilis_network::gossip",
        "global reassembly budget breached; incoming shard group dropped",
    );
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    let chunk = "x".repeat(REASSEMBLY_GROUP_MAX_BYTES / 2);
    // Sybil authors each stay under their own budget until the global
    // backstop bites; the newcomer is refused rather than evicting an
    // honest author's transfer.
    let mut fitted = 0usize;
    for author in 0..64u32 {
        let sybil_group = group(&format!("00000000-0000-4000-8000-0000000000{author:02x}"));
        match ingest(
            &mut store,
            &shard_msg(
                &chunk,
                &format!("sybil-{author}"),
                Shard {
                    group: sybil_group,
                    index: 0,
                    total: 2,
                },
            ),
            now,
        ) {
            ShardIngest::Buffered => fitted += 1,
            ShardIngest::Dropped => break,
            ShardIngest::Complete(_) => panic!("nothing completes here"),
        }
    }
    assert!(
        fitted <= REASSEMBLY_TOTAL_BUDGET_BYTES / (REASSEMBLY_GROUP_MAX_BYTES / 2),
        "global backstop caps buffered bytes across Sybil authors"
    );
    assert!(
        store.ledger.total <= REASSEMBLY_TOTAL_BUDGET_BYTES,
        "the global budget refuses the newcomer"
    );
}

/// The Sybil property, and the reason the budget is per author at all: a
/// flooder exhausts its own allowance and leaves everyone else's alone.
///
/// `author_budget_evicts_the_stalest_group` above drives a single author,
/// so it pins *which* group goes without pinning *whose*. Named to match
/// `habilis_network_doc`'s `a_floods_orphans_do_not_evict_another_authors`, which
/// states the same rule over the other store.
#[test]
fn a_floods_groups_do_not_evict_another_authors() {
    let _guard = ::habilis_network_test_tracing::init();
    ::habilis_network_test_tracing::expect_warn(
        "habilis_network::gossip",
        "author reassembly budget breached; stalest partial group evicted",
    );
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    let chunk = "x".repeat(REASSEMBLY_GROUP_MAX_BYTES / 2 + 64);

    // One honest partial transfer, parked.
    let honest = group("00000000-0000-4000-8000-0000000000aa");
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    &chunk,
                    "honest",
                    Shard {
                        group: honest.clone(),
                        index: 0,
                        total: 2,
                    },
                ),
                now,
            ),
            ShardIngest::Buffered
        ),
        "one author's flood does not evict another author's groups"
    );

    // A flooder then burns through its own allowance several times over.
    for round in 0..8u32 {
        let flood = group(&format!("00000000-0000-4000-8000-0000000000{round:02x}"));
        let _ = ingest(
            &mut store,
            &shard_msg(
                &chunk,
                "flooder",
                Shard {
                    group: flood,
                    index: 0,
                    total: 2,
                },
            ),
            now,
        );
    }

    let flooder_groups = store
        .groups
        .keys()
        .filter(|key| key.0 == author_of("flooder"))
        .count();
    assert!(
        flooder_groups < 8,
        "the flood must actually breach its own budget, or this proves nothing"
    );
    assert!(
        store.groups.keys().any(|key| key.1 == honest),
        "the honest author's partial transfer survived the flood"
    );
}

#[test]
fn stale_groups_are_swept_and_release_budget() {
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    ingest(
        &mut store,
        &shard_msg(
            "x",
            "a",
            Shard {
                group: group_a(),
                index: 0,
                total: 3,
            },
        ),
        start,
    );
    // Progress (a NEW slot) refreshes the group's clock...
    let touched = start + REASSEMBLY_STALE.saturating_sub(Duration::from_secs(1));
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "y",
                    "a",
                    Shard {
                        group: group_a(),
                        index: 1,
                        total: 3
                    }
                ),
                touched
            ),
            ShardIngest::Buffered
        ),
        "a stale group is swept on the next shard"
    );
    // ...but a duplicate slot does NOT — no attacker keepalive via resends.
    let dup_at = touched + REASSEMBLY_STALE.saturating_sub(Duration::from_secs(1));
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "x",
                    "a",
                    Shard {
                        group: group_a(),
                        index: 0,
                        total: 3
                    }
                ),
                dup_at
            ),
            ShardIngest::Dropped
        ),
        "a fresh shard after the sweep is accepted"
    );
    assert_eq!(
        store
            .sweep_stale(touched + REASSEMBLY_STALE.saturating_sub(Duration::from_secs(1)))
            .count(),
        0,
        "a progressing group survives the sweep"
    );
    assert_eq!(
        store.sweep_stale(touched + REASSEMBLY_STALE).count(),
        1,
        "a group with no new slots is reaped at the idle TTL (the dup did not refresh)"
    );
    assert_eq!(
        store.ledger.total, 0,
        "a sweep returns the total budget to zero"
    );
    assert!(
        store.ledger.authors.is_empty(),
        "a sweep leaves no author bytes"
    );
}

#[test]
fn a_trickling_group_is_reaped_at_the_lifetime_ceiling() {
    use habilis_network_util::consts::REASSEMBLY_MAX_GROUP_LIFETIME;
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    // One new shard per idle window keeps the group alive under the idle
    // TTL alone — feed progress right up to the lifetime ceiling.
    let total = 64u32;
    let mut at = start;
    let mut index = 0u32;
    while at.duration_since(start) < REASSEMBLY_MAX_GROUP_LIFETIME {
        ingest(
            &mut store,
            &shard_msg(
                "x",
                "a",
                Shard {
                    group: group_a(),
                    index: index % total,
                    total,
                },
            ),
            at,
        );
        index += 1;
        at += REASSEMBLY_STALE.saturating_sub(Duration::from_secs(1));
    }
    assert_eq!(store.groups.len(), 1, "the trickle kept the group alive");
    assert_eq!(
        store
            .sweep_stale(start + REASSEMBLY_MAX_GROUP_LIFETIME)
            .count(),
        1,
        "the lifetime ceiling reaps it regardless of progress"
    );
    assert_eq!(
        store.ledger.total, 0,
        "a reaped trickling group releases its bytes"
    );
}

#[test]
fn completion_releases_the_budget() {
    let _guard = ::habilis_network_test_tracing::init();
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    ingest(
        &mut store,
        &shard_msg(
            "a",
            "a",
            Shard {
                group: group_a(),
                index: 0,
                total: 2,
            },
        ),
        now,
    );
    assert!(
        store.ledger.total > 0,
        "a partial group holds budget before completion"
    );
    assert!(
        matches!(
            ingest(
                &mut store,
                &shard_msg(
                    "b",
                    "a",
                    Shard {
                        group: group_a(),
                        index: 1,
                        total: 2
                    }
                ),
                now
            ),
            ShardIngest::Complete(_)
        ),
        "the completing shard is accepted"
    );
    assert_eq!(
        store.ledger.total, 0,
        "completion releases the total budget"
    );
    assert!(
        store.ledger.authors.is_empty(),
        "completion releases the author budget"
    );
    assert!(
        store.groups.is_empty(),
        "completion leaves no groups behind"
    );
}

/// A store that holds the shards `held` of a group of `total`, all ingested at `start`.
fn partial(uuid: &str, held: &[u32], total: u32, start: Instant) -> ReassemblyStore {
    let mut store = ReassemblyStore::default();
    for index in held {
        give(&mut store, uuid, *index, total, start);
    }
    store
}

fn give(store: &mut ReassemblyStore, uuid: &str, index: u32, total: u32, now: Instant) {
    let shard = Shard::new(group(uuid), total).index(index);
    let _ = ingest(store, &shard_msg("x", "a", shard), now);
}

fn just_before(at: Instant) -> Instant {
    at.checked_sub(Duration::from_millis(1))
        .expect("a test time is past the start of the clock")
}

const UUID: &str = "00000000-0000-4000-8000-0000000000a1";

fn asks(store: &mut ReassemblyStore, now: Instant) -> Vec<RepairTicket> {
    store.take_asks(now).collect()
}

#[test]
fn an_ask_is_due_after_the_idle_time_and_not_before() {
    let start = Instant::now();
    let mut store = partial(UUID, &[0, 2], 20, start);
    assert_eq!(
        store.next_ask_at(),
        Some(start + REASSEMBLY_ASK_IDLE),
        "the store wakes at another time than the ask is due"
    );
    let early = just_before(start + REASSEMBLY_ASK_IDLE);
    assert_eq!(
        asks(&mut store, early),
        Vec::new(),
        "no ask before the idle time"
    );
    let tickets = asks(&mut store, start + REASSEMBLY_ASK_IDLE);
    assert_eq!(tickets.len(), 1, "one ask for one group");
    assert!(!tickets[0].is_complete(), "a partial group is complete");
    assert_eq!(
        tickets[0].author,
        author_of("a"),
        "the ask goes to the sending key"
    );
    assert_eq!(
        (tickets[0].held, tickets[0].total),
        (2, 20),
        "the ticket counts other shards than the store holds"
    );
    assert_eq!(
        tickets[0].missing,
        vec![1..=1, 3..=19],
        "the ask names other shards than the lowest missing ones"
    );
}

#[test]
fn the_next_burst_is_asked_when_three_quarters_of_the_last_one_came() {
    let start = Instant::now();
    let mut store = partial(UUID, &[0], 1000, start);
    let first = start + REASSEMBLY_ASK_IDLE;
    assert_eq!(
        asks(&mut store, first)[0].missing,
        vec![1..=256],
        "the ask names other shards than the lowest missing ones"
    );
    let arrival = first + Duration::from_millis(100);
    for index in 1..=191 {
        give(&mut store, UUID, index, 1000, arrival);
    }
    assert_eq!(
        asks(&mut store, arrival),
        Vec::new(),
        "191 of 256 is under 3/4"
    );
    give(&mut store, UUID, 192, 1000, arrival);
    assert_eq!(
        store.next_ask_at().map(|at| at <= arrival),
        Some(true),
        "the store wakes at another time than the ask is due"
    );
    assert_eq!(
        asks(&mut store, arrival)[0].missing,
        vec![193..=448],
        "the ask names other shards than the lowest missing ones"
    );
}

#[test]
fn an_ask_that_brought_part_of_its_burst_is_repeated_after_the_idle_time() {
    let start = Instant::now();
    let mut store = partial(UUID, &[0], 1000, start);
    let first = start + REASSEMBLY_ASK_IDLE;
    let _ = asks(&mut store, first);
    let arrival = first + Duration::from_secs(1);
    give(&mut store, UUID, 1, 1000, arrival);
    let due = arrival + REASSEMBLY_ASK_IDLE;
    assert_eq!(
        asks(&mut store, just_before(due)),
        Vec::new(),
        "a ticket or a missing range where none is due"
    );
    assert_eq!(
        asks(&mut store, due)[0].missing,
        vec![2..=257],
        "the ask names other shards than the lowest missing ones"
    );
}

#[test]
fn asks_with_no_answer_back_off_up_to_the_longest_wait() {
    let start = Instant::now();
    let mut store = partial(UUID, &[0], 3, start);
    let mut at = start + REASSEMBLY_ASK_IDLE;
    assert_eq!(
        asks(&mut store, at).len(),
        1,
        "another count of tickets or ranges than expected"
    );
    for seconds in [2, 4, 8, 16, 32, 60, 60] {
        let due = at + Duration::from_secs(seconds);
        assert_eq!(
            asks(&mut store, just_before(due)),
            Vec::new(),
            "an ask before the {seconds} s wait ended"
        );
        assert_eq!(asks(&mut store, due).len(), 1, "no ask after {seconds} s");
        at = due;
    }
    // A shard ends the back-off.
    give(&mut store, UUID, 1, 3, at);
    assert_eq!(
        asks(&mut store, at + REASSEMBLY_ASK_IDLE).len(),
        1,
        "another count of tickets or ranges than expected"
    );
}

#[test]
fn an_ask_names_at_most_256_shards_in_at_most_64_ranges() {
    let start = Instant::now();
    let due = start + REASSEMBLY_ASK_IDLE;
    // Every other shard is held, so each gap is one shard: the range limit ends the ask.
    let every_other: Vec<u32> = (0..100).map(|index| index * 2).collect();
    let mut store = partial(UUID, &every_other, 1000, start);
    let ticket = asks(&mut store, due).remove(0);
    assert_eq!(
        ticket.missing.len(),
        64,
        "another count of tickets or ranges than expected"
    );
    assert_eq!(
        ticket.missing.first(),
        Some(&(1..=1)),
        "the ask names other shards than the lowest missing ones"
    );
    assert_eq!(
        ticket.missing.last(),
        Some(&(127..=127)),
        "the ask names other shards than the lowest missing ones"
    );
    // Wide gaps: the shard limit ends it inside a range.
    let mut wide = partial(UUID, &[0, 101, 500], 1000, start);
    assert_eq!(
        asks(&mut wide, due)[0].missing,
        vec![1..=100, 102..=257],
        "the ask names other shards than the lowest missing ones"
    );
}

/// The walk for the gaps ends where the ask is full, so one ask of a large group does not read
/// every slot that the group holds.
#[test]
fn the_walk_for_gaps_ends_where_the_ask_is_full() {
    let mut read = 0_u32;
    let held = (0..20_000).step_by(2).inspect(|_| read += 1);
    let ranges = slot_map::missing_ranges(held, 20_000, 256, 64);
    assert_eq!(ranges.len(), 64, "another count of ranges than the limit");
    assert_eq!(read, 66, "the walk read past the end of the ask");
}

/// An ask that named nothing must not count as answered, or it would be due again at once for ever.
#[test]
fn an_ask_that_named_nothing_waits_the_idle_time() {
    let delay = group_rules::ask_delay(AskState::Asked {
        size: 0,
        came: 0,
        gained: false,
        silent: 0,
    });
    assert_eq!(delay, REASSEMBLY_ASK_IDLE, "an empty ask is due at once");
}

/// Gives the shards `indexes` of a group of 10000 one each 500 ms, takes what is due after each, and
/// returns each ask with the time that it came at, counted from `start`.
fn trickle(
    store: &mut ReassemblyStore,
    indexes: &[u32],
    start: Instant,
) -> Vec<(u128, RepairTicket)> {
    let mut told = Vec::new();
    for (step, index) in (0_u32..).zip(indexes) {
        let after = Duration::from_millis(500) * step;
        give(store, UUID, *index, 10_000, start + after);
        for ticket in asks(store, start + after) {
            told.push((after.as_millis(), ticket));
        }
    }
    told
}

/// A group with more holes than one ask holds is asked for while it still gains, 2 s after its
/// birth and then 2 s after each ask, and only for what lies below its highest shard.
#[test]
fn a_gaining_group_with_many_holes_is_asked_every_idle_time() {
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let indexes: Vec<u32> = (0..9).map(|step| step * 400).collect();
    let told = trickle(&mut store, &indexes, start);
    let times: Vec<u128> = told.iter().map(|(at, _)| *at).collect();
    assert_eq!(times, [2000, 4000], "asks at other times than each 2 s");
    let highest_at_first = 1600;
    let above = told[0]
        .1
        .missing
        .iter()
        .find(|range| *range.end() >= highest_at_first);
    assert_eq!(above, None, "the ask names a shard above the highest held");
}

/// A group with no more holes than one ask holds waits until it stops gaining.
#[test]
fn a_gaining_group_with_few_holes_is_not_asked() {
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let indexes: Vec<u32> = (0..9).map(|step| step * 20).collect();
    let told = trickle(&mut store, &indexes, start);
    assert_eq!(
        told.len(),
        0,
        "a gaining group with few holes was asked for"
    );
}

/// A group that fills its holes while an ask is out is not behind any more, so it waits again
/// until it stops gaining.
#[test]
fn a_group_that_catches_up_while_an_ask_is_out_waits_to_stop_gaining() {
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    give(&mut store, UUID, 400, 1000, start);
    let asked = start + REASSEMBLY_ASK_IDLE;
    let first = asks(&mut store, asked);
    assert_eq!(
        first[0].missing,
        [RangeInclusive::new(0, 255)],
        "another first ask"
    );

    let gained = asked + Duration::from_secs(1);
    for index in 0..=150 {
        give(&mut store, UUID, index, 1000, gained);
    }
    let behind_due = asked + REASSEMBLY_ASK_IDLE;
    assert_eq!(
        asks(&mut store, behind_due).len(),
        0,
        "asked while it gains"
    );
    let due = gained + REASSEMBLY_ASK_IDLE;
    assert_eq!(
        asks(&mut store, just_before(due)).len(),
        0,
        "asked too soon"
    );
    assert_eq!(asks(&mut store, due).len(), 1, "not asked after it stopped");
}

#[test]
fn a_group_that_completes_says_so_once() {
    let start = Instant::now();
    let mut store = partial(UUID, &[0, 1], 3, start);
    assert_eq!(
        store.take_asks(start).count(),
        0,
        "a partial group is not complete"
    );
    give(&mut store, UUID, 2, 3, start);
    let tickets: Vec<_> = store.take_asks(start).collect();
    assert_eq!(tickets.len(), 1, "another count of tickets than one");
    assert!(tickets[0].is_complete(), "a whole group is not complete");
    assert_eq!(
        (tickets[0].held, tickets[0].total),
        (3, 3),
        "the ticket counts other shards than the whole group"
    );
    assert_eq!(
        tickets[0].missing,
        Vec::new(),
        "a whole group lacks a shard"
    );
    assert_eq!(store.take_asks(start).count(), 0, "complete came twice");
    assert_eq!(
        asks(&mut store, start + Duration::from_hours(1)),
        Vec::new(),
        "a whole group is asked for"
    );
    assert_eq!(
        store.next_ask_at(),
        None,
        "no group waits, so the store sets no timer"
    );
}

/// Two keys use one nickname. Each stalls a group, and each ask names the key that sent the
/// shards, so it goes to the key that holds them.
#[test]
fn an_ask_of_a_twin_nickname_goes_to_the_key_that_sent_the_shards() {
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let old_group = group("00000000-0000-4000-8000-0000000000a1");
    let new_group = group("00000000-0000-4000-8000-0000000000a2");
    for (key, shard_group) in [("old", &old_group), ("new", &new_group)] {
        let shard = Shard::new(shard_group.clone(), 20);
        ingest(&mut store, &shard_msg("body", key, shard), start);
    }

    let mut tickets = asks(&mut store, start + REASSEMBLY_ASK_IDLE);
    tickets.sort_by_key(|ticket| ticket.group.to_string());

    let authors: Vec<AuthorKey> = tickets.iter().map(|ticket| ticket.author).collect();
    assert_eq!(
        authors,
        [author_of("old"), author_of("new")],
        "an ask names a key other than the one that sent the shards"
    );
}

#[test]
fn complete_is_said_again_at_most_once_in_the_idle_time() {
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let again = |told: &mut ReassemblyStore, now: Instant| {
        told.complete_again(author_of("a"), group(UUID), 3, now);
        asks(told, now).len()
    };
    assert_eq!(again(&mut store, start), 1, "the author was not told again");
    let soon = just_before(start + REASSEMBLY_ASK_IDLE);
    assert_eq!(
        again(&mut store, soon),
        0,
        "told twice inside the idle time"
    );
    let later = start + REASSEMBLY_ASK_IDLE;
    assert_eq!(again(&mut store, later), 1, "not told after the idle time");
}

#[test]
fn a_message_that_is_no_shard_gives_no_ask_and_no_timer() {
    let mut store = ReassemblyStore::default();
    let start = Instant::now();
    let mut plain = Message::new_app(
        &MeshId::from("test"),
        &Nickname::from("author"),
        AppFrameParams {
            tag: crate::AppTag::try_new("app_msg").expect("a valid app tag"),
            to: None,
            corr: None,
            body: MessageBody::from("hi"),
        },
    );
    plain.shard = None;
    let _ = ingest(
        &mut store,
        &Verified::fixture_unchecked(plain, author_of("a")),
        start,
    );
    assert_eq!(
        store.next_ask_at(),
        None,
        "no group waits, so the store sets no timer"
    );
    assert_eq!(
        asks(&mut store, start + REASSEMBLY_ASK_IDLE),
        Vec::new(),
        "a ticket or a missing range where none is due"
    );
}

#[test]
fn shard_cache_serves_requested_frames_and_evicts_whole_groups() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut cache = super::ShardCache::default();
    let first = group("00000000-0000-4000-8000-0000000000c1");
    let frame =
        |tag: u8, len: usize| messages::WireFrame::fixture_raw(bytes::Bytes::from(vec![tag; len]));
    cache.insert(
        first.clone(),
        CacheReach::Broadcast,
        vec![frame(1, 10), frame(2, 10)],
    );
    let served: Vec<_> = cache.frames(&first, &[1..=1, 7..=7]).collect();
    assert_eq!(served.len(), 1, "out-of-range idx skipped");
    assert_eq!(
        served[0].as_bytes()[0],
        2,
        "the shard cache serves the requested frame"
    );

    // A budget-filling newcomer evicts the oldest group whole.
    let second = group("00000000-0000-4000-8000-0000000000c2");
    cache.insert(
        second.clone(),
        CacheReach::Broadcast,
        vec![frame(3, SHARD_CACHE_BUDGET_BYTES)],
    );
    let evicted: Vec<_> = cache.frames(&first, &[RangeInclusive::new(0, 0)]).collect();
    assert!(evicted.is_empty(), "old group evicted");
    let kept: Vec<_> = cache
        .frames(&second, &[RangeInclusive::new(0, 0)])
        .collect();
    assert_eq!(kept.len(), 1, "the newest group always stays");
}

#[test]
fn a_full_private_group_evicts_no_broadcast_group_and_a_broadcast_group_drops_early() {
    let mut cache = super::ShardCache::default();
    let shared = group("00000000-0000-4000-8000-0000000000d1");
    let private = group("00000000-0000-4000-8000-0000000000d2");
    let frame = |len: usize| messages::WireFrame::fixture_raw(bytes::Bytes::from(vec![0; len]));
    cache.insert(shared.clone(), CacheReach::Broadcast, vec![frame(10)]);
    cache.insert(
        private.clone(),
        CacheReach::Private,
        vec![frame(SHARD_CACHE_BUDGET_BYTES)],
    );
    let kept = cache.frames(&shared, &[RangeInclusive::new(0, 0)]).count();
    assert_eq!(kept, 1, "a private group evicted the broadcast group");
    assert_eq!(
        cache.size(),
        (2, SHARD_CACHE_BUDGET_BYTES + 10),
        "both groups count"
    );

    assert!(
        !cache.drop_broadcast(&private),
        "a private group was dropped as a broadcast one"
    );
    assert!(
        cache.drop_broadcast(&shared),
        "the broadcast group was not found"
    );
    let left = cache.frames(&shared, &[RangeInclusive::new(0, 0)]).count();
    assert_eq!(left, 0, "a dropped group is still served");
    assert_eq!(
        cache.size(),
        (1, SHARD_CACHE_BUDGET_BYTES),
        "the dropped bytes still count"
    );
}

/// A peer names the ranges, so the cache bounds what one ask reads.
#[test]
fn one_ask_of_every_index_gets_the_most_shards_of_an_ask_and_no_more() {
    let mut cache = super::ShardCache::default();
    let shared = group("00000000-0000-4000-8000-0000000000e1");
    let frame = messages::WireFrame::fixture_raw(bytes::Bytes::from(vec![0; 1]));
    cache.insert(shared.clone(), CacheReach::Broadcast, vec![frame; 1000]);
    let most = REASSEMBLY_ASK_MAX_SHARDS as usize;
    let served = cache
        .frames(&shared, &[RangeInclusive::new(0, u32::MAX)])
        .count();
    assert_eq!(served, most, "one ask got more than an ask may");
    let split = cache.frames(&shared, &[0..=199, 500..=999]).count();
    assert_eq!(split, most, "the limit counts each range on its own");
}

#[test]
fn author_budget_never_exceeded_under_random_streams() {
    let _guard = ::habilis_network_test_tracing::init();
    // Property-ish sweep: many interleaved groups from two authors, with
    // crafted totals; whatever the interleaving, the store's accounting
    // never exceeds the budgets.
    let now = Instant::now();
    let mut store = ReassemblyStore::default();
    let chunk = "x".repeat(4096);
    for round in 0..2048u32 {
        let author = if round % 3 == 0 { "a" } else { "b" };
        let group = group(&format!(
            "00000000-0000-4000-8000-0000000{:05x}",
            round % 37
        ));
        let _ = ingest(
            &mut store,
            &shard_msg(
                &chunk,
                author,
                Shard {
                    group,
                    index: round % 5,
                    total: u32::MAX,
                },
            ),
            now,
        );
        assert!(
            store.ledger.total <= REASSEMBLY_TOTAL_BUDGET_BYTES,
            "the total budget is never exceeded under random streams"
        );
        let authors = &store.ledger.authors;
        assert!(
            authors
                .values()
                .all(|bytes| *bytes <= REASSEMBLY_AUTHOR_BUDGET_BYTES),
            "the author budget is never exceeded under random streams"
        );
    }
}

#[test]
fn a_small_group_that_lost_a_shard_completes_from_its_ask() {
    let start = Instant::now();
    let mut store = partial(UUID, &[0], 2, start);
    let due = start + REASSEMBLY_ASK_IDLE;
    assert_eq!(
        asks(&mut store, due)[0].missing,
        vec![1..=1],
        "the ask names the lost shard"
    );
    let second = shard_msg("two", "a", Shard::new(group(UUID), 2).index(1));
    assert!(
        matches!(ingest(&mut store, &second, due), ShardIngest::Complete(_)),
        "the re-served shard completes the small group"
    );
}

/// A shard whose index is not below its total never fills a slot: two such shards must not complete
/// a group of two whose slot 1 never arrived.
#[test]
fn shards_past_the_total_do_not_complete_a_group() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut store = ReassemblyStore::default();
    let now = Instant::now();
    let first = shard_msg("a", "author", Shard::new(group_a(), 2));
    let second = shard_msg("b", "author", Shard::new(group_a(), 2).index(5));
    let _ = ingest(&mut store, &first, now);
    let outcome = ingest(&mut store, &second, now);
    assert!(
        matches!(outcome, ShardIngest::Dropped),
        "slots 0 and 5 of a group of two completed it, slot 1 missing: {outcome:?}"
    );
}

/// A header past the tripwire of `MAX_SHARD_TOTAL`, or below two, is refused at ingest too.
#[test]
fn a_total_outside_the_bounds_is_dropped_at_ingest() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut store = ReassemblyStore::default();
    let now = Instant::now();
    for total in [0, 1, MAX_SHARD_TOTAL + 1] {
        let shard = shard_msg("a", "author", Shard::new(group_a(), total));
        let outcome = ingest(&mut store, &shard, now);
        assert!(
            matches!(outcome, ShardIngest::Dropped),
            "a total of {total} was buffered: {outcome:?}"
        );
    }
}

#[test]
fn escaped_len_counts_json_escapes() {
    assert_eq!(
        escaped_char_len('a'),
        1,
        "a plain ascii char counts one byte"
    );
    assert_eq!(
        escaped_char_len('"'),
        2,
        "a quote counts as two escape bytes"
    );
    assert_eq!(
        escaped_char_len('\\'),
        2,
        "a backslash counts as two escape bytes"
    );
    assert_eq!(
        escaped_char_len('\n'),
        2,
        "a newline counts as two escape bytes"
    );
    assert_eq!(
        escaped_char_len('世'),
        3,
        "kept as 3-byte UTF-8, not \\u-escaped"
    );
}

#[test]
fn chunks_concatenate_back_and_respect_budget() {
    let body = "0123456789".repeat(6); // 60 ASCII bytes
    let cut = split_body(&body, 16).expect("60 bytes at budget 16 fits in MAX shards");
    let chunks: Vec<&str> = cut.chunks(&body).collect();
    assert!(chunks.len() > 1, "the body must actually split");
    assert!(
        chunks.len() <= MAX_SHARD_TOTAL as usize,
        "the shard count stays within the protocol maximum"
    );
    assert_eq!(chunks.concat(), body, "chunks reassemble to the original");
    for chunk in &chunks {
        let escaped: usize = chunk.chars().map(escaped_char_len).sum();
        assert!(escaped <= 16, "each chunk's escaped length fits the budget");
    }
}

#[test]
fn splits_multibyte_on_char_boundaries() {
    let body = "héllo🌍".repeat(8); // 2-byte é and 4-byte emoji
    let cut = split_body(&body, 8).expect("fits in MAX shards");
    let chunks: Vec<&str> = cut.chunks(&body).collect();
    assert_eq!(chunks.concat(), body, "no char is split mid-codepoint");
    assert!(
        chunks.iter().all(|chunk| !chunk.is_empty()),
        "no shard is empty"
    );
}

#[test]
fn refuses_a_body_needing_too_many_parts() {
    // One byte per shard would need one shard per byte; a body one byte past
    // `MAX_SHARD_TOTAL` therefore needs more than the cap and is refused.
    let body = "x".repeat(MAX_SHARD_TOTAL as usize + 1);
    assert!(
        split_body(&body, 1).is_none(),
        "a body that needs more shards than the cap is refused"
    );
}

#[test]
fn a_zero_budget_is_refused() {
    assert!(
        split_body("a", 0).is_none(),
        "no shard holds a byte when the budget is zero"
    );
}

#[test]
fn a_full_shard_at_the_budget_stays_under_the_wire_cap() {
    let empty = shard_msg("", "a", probe_shard(&group_a()));
    let budget = shard_body_budget(MAX_MESSAGE_SIZE, empty.wire_len());
    assert!(
        budget > 0 && budget < MAX_MESSAGE_SIZE,
        "the budget is a part of the cap: {budget}"
    );
    let full = shard_msg(&"x".repeat(budget), "a", probe_shard(&group_a()));
    assert!(
        full.wire_len() <= MAX_MESSAGE_SIZE,
        "a full shard is {} bytes",
        full.wire_len()
    );
}

/// The shards are pinned: a peer counts them and joins them again, so a cut that moves changes the
/// wire.
#[test]
fn a_cut_falls_before_the_character_that_does_not_fit() {
    // At 4 escaped bytes: a quote that does not fit whole, a newline with a 2-byte char, a 3-byte
    // char, a 4-byte char and a backslash.
    let body = "abc\"d\né世🌍\\";

    let cut = split_body(body, 4).expect("the body fits the shard cap");

    let chunks: Vec<&str> = cut.chunks(body).collect();
    assert_eq!(
        chunks,
        ["abc", "\"d", "\né", "世", "🌍", "\\"],
        "the shards at a budget of 4"
    );
    assert_eq!(cut.count(), chunks.len(), "the count of the shards");
    assert_eq!(cut.range(2), 5..8, "the bytes of the third shard");
}

/// The shards that a walk of 1 char at a time gives: each takes chars while their escaped length
/// fits the budget. `None` when a char does not fit a shard of its own.
fn cut_by_character(body: &str, budget: usize) -> Option<Vec<&str>> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut used = 0;
    for (offset, ch) in body.char_indices() {
        let cost = escaped_char_len(ch);
        if cost > budget {
            return None;
        }
        if used + cost > budget {
            chunks.push(&body[start..offset]);
            start = offset;
            used = 0;
        }
        used += cost;
    }
    if start < body.len() {
        chunks.push(&body[start..]);
    }
    Some(chunks)
}

fn assert_cut_by_character(body: &str, budget: usize) {
    let cut = split_body(body, budget);
    let chunks: Option<Vec<&str>> = cut.as_ref().map(|cut| cut.chunks(body).collect());
    let expected = cut_by_character(body, budget).filter(|_| budget > 0);
    assert_eq!(chunks, expected, "the shards of {body:?} at {budget}");
}

/// Each kind of cost and of length: plain, the 2-byte escapes, the 6-byte escapes, and chars of 2,
/// 3 and 4 bytes.
const CUT_CHARACTERS: [char; 14] = [
    'a', ' ', '"', '\\', '\n', '\t', '\r', '\0', '\u{1f}', '\u{7f}', 'é', '世', '🌍', '\u{c}',
];

#[test]
fn each_character_at_each_place_of_a_word_is_cut_as_by_character() {
    for character in CUT_CHARACTERS {
        for before in 0..17 {
            let body = format!(
                "{}{character}{character}tail of the body",
                "a".repeat(before)
            );
            for budget in 0..40 {
                assert_cut_by_character(&body, budget);
            }
        }
    }
}

#[test]
fn prop_a_mix_of_characters_is_cut_as_by_character() {
    Property::new(512).check(|input| {
        let pattern: Vec<char> =
            collection(input, 1..=48, |input| Ok(*input.choose(&CUT_CHARACTERS)?))?;
        let short = String::from_iter(pattern);
        assert_cut_by_character(&short, input.int_in_range(1..=64)?);
        // About the budget of a real shard.
        assert_cut_by_character(&short.repeat(400), input.int_in_range(3300..=3700)?);
        Ok(())
    });
}

/// The shard frames of `body` as the sender builds them: split at `budget`, one frame per chunk.
fn shards_of(body: &str, budget: usize) -> Vec<Verified> {
    let cut = split_body(body, budget).expect("the body fits the shard cap");
    let chunks: Vec<&str> = cut.chunks(body).collect();
    let total = u32::try_from(chunks.len()).expect("the chunk count is bounded by MAX_SHARD_TOTAL");
    chunks
        .iter()
        .enumerate()
        .map(|(index, chunk)| {
            let index = u32::try_from(index).expect("the index is under the total");
            shard_msg(chunk, "a", Shard::new(group_a(), total).index(index))
        })
        .collect()
}

/// Ingest `frames` last to first, as a lossy network can reorder them, and return the logical body.
fn reassembled(frames: &[Verified]) -> String {
    let mut store = ReassemblyStore::default();
    let now = Instant::now();
    let mut done = None;
    let last_to_first = frames.iter().rev();
    for frame in last_to_first {
        if let ShardIngest::Complete(logical) = ingest(&mut store, frame, now) {
            done = Some(logical.body.as_str().to_owned());
        }
    }
    done.expect("the last shard completes the group")
}

#[test]
fn a_split_body_reassembles_through_the_real_store_at_every_budget() {
    // 1-, 2-, 3- and 4-byte chars and the escaped ones, so a shard edge falls on every kind.
    let body = "a é 世 🌍 \" \\ \n".repeat(30);
    for budget in 4..=64 {
        let cut = split_body(&body, budget).expect("the body fits the shard cap");
        for chunk in cut.chunks(&body) {
            let escaped: usize = chunk.chars().map(escaped_char_len).sum();
            assert!(
                escaped <= budget,
                "a chunk of {escaped} escaped bytes is over budget {budget}"
            );
        }
        let frames = shards_of(&body, budget);
        assert!(frames.len() > 1, "budget {budget} splits the body");
        assert_eq!(
            reassembled(&frames),
            body,
            "the store joins the shards at budget {budget}"
        );
    }
}

#[test]
fn a_body_over_one_frame_splits_into_frames_that_each_fit_and_reassembles() {
    let body = "é0123456789 \"quoted\" 世界 🌍\n".repeat(400); // about 12 KB
    let empty = shard_msg("", "a", probe_shard(&group_a()));
    let frames = shards_of(&body, shard_body_budget(MAX_MESSAGE_SIZE, empty.wire_len()));
    for frame in &frames {
        assert!(
            frame.wire_len() <= MAX_MESSAGE_SIZE,
            "a shard of {} bytes is over the wire cap",
            frame.wire_len()
        );
    }
    assert_eq!(
        reassembled(&frames),
        body,
        "the real store gives back the body"
    );
}
