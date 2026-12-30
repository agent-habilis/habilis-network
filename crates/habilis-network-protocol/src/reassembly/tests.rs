//! Tests of the multipart reassembly.

use habilis_network_util::clock::Instant;
use std::collections::HashMap;
use std::time::Duration;

use super::{
    ReassemblyStore, ShardIngest, escaped_char_len, probe_shard, shard_body_budget, split_body,
};
use crate::messages::Verified;
use crate::{AppFrameParams, AuthorKey, MeshId, Message, MessageBody, Nickname, Shard, ShardGroup};
use habilis_network_util::consts::{
    MAX_MESSAGE_SIZE, MAX_SHARD_TOTAL, REASSEMBLY_AUTHOR_BUDGET_BYTES, REASSEMBLY_GROUP_MAX_BYTES,
    REASSEMBLY_STALE, REASSEMBLY_TOTAL_BUDGET_BYTES,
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
        store.sweep_stale(start + REASSEMBLY_STALE + Duration::from_secs(1)),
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
        store.sweep_stale(touched + REASSEMBLY_STALE.saturating_sub(Duration::from_secs(1))),
        0,
        "a progressing group survives the sweep"
    );
    assert_eq!(
        store.sweep_stale(touched + REASSEMBLY_STALE),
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
        store.sweep_stale(start + REASSEMBLY_MAX_GROUP_LIFETIME),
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

#[test]
fn repair_tickets_target_every_stalled_group_once_per_window() {
    use habilis_network_util::consts::REASSEMBLY_REPAIR_IDLE;
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    // A small group and a big one: both are repaired from the sender's cache.
    let small = group("00000000-0000-4000-8000-00000000000a");
    let big = group("00000000-0000-4000-8000-00000000000b");
    ingest(
        &mut store,
        &shard_msg(
            "s",
            "a",
            Shard {
                group: small,
                index: 0,
                total: 2,
            },
        ),
        start,
    );
    ingest(
        &mut store,
        &shard_msg(
            "b",
            "a",
            Shard {
                group: big.clone(),
                index: 0,
                total: 20,
            },
        ),
        start,
    );
    ingest(
        &mut store,
        &shard_msg(
            "b",
            "a",
            Shard {
                group: big.clone(),
                index: 2,
                total: 20,
            },
        ),
        start,
    );

    // Not stalled yet — no tickets.
    let early: Vec<_> = store.repair_tickets(start).collect();
    assert!(
        early.is_empty(),
        "no repair ticket is due before the window"
    );

    // Stalled: only the big group is ticketed, with exactly its gaps.
    let stalled = start + REASSEMBLY_REPAIR_IDLE;
    let tickets: Vec<_> = store.repair_tickets(stalled).collect();
    assert_eq!(
        tickets.len(),
        2,
        "every stalled group is ticketed, small ones too"
    );
    let big_ticket = tickets
        .iter()
        .find(|ticket| ticket.group == big)
        .expect("the big group is ticketed");
    assert_eq!(
        big_ticket.group, big,
        "the repair ticket targets the stalled big group"
    );
    assert_eq!(
        big_ticket.author,
        author_of("a"),
        "the repair ticket names the key that sent the shards"
    );
    assert!(
        !big_ticket.missing.contains(&0),
        "the repair ticket does not ask for shard 0, which is held"
    );
    assert!(
        !big_ticket.missing.contains(&2),
        "the repair ticket does not ask for shard 2, which is held"
    );
    assert!(
        big_ticket.missing.contains(&1),
        "the repair ticket asks for the missing shard 1"
    );

    // Asked once per window — the immediate re-check yields nothing.
    let asked_again: Vec<_> = store.repair_tickets(stalled).collect();
    assert!(
        asked_again.is_empty(),
        "the repair ticket is not asked again inside the window"
    );
    // The next window asks again.
    let next = stalled + REASSEMBLY_REPAIR_IDLE;
    let next_tickets: Vec<_> = store.repair_tickets(next).collect();
    assert_eq!(
        next_tickets.len(),
        2,
        "the next window issues one repair ticket per stalled group"
    );
}

/// Two keys use one nickname. Each stalls a big group, and each ticket names the key that sent
/// the shards, so the repair ask goes to the key that holds them.
#[test]
fn a_repair_ticket_of_a_twin_nickname_goes_to_the_key_that_sent_the_shards() {
    use habilis_network_util::consts::REASSEMBLY_REPAIR_IDLE;
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let old_group = group("00000000-0000-4000-8000-0000000000a1");
    let new_group = group("00000000-0000-4000-8000-0000000000a2");
    for (key, shard_group) in [("old", &old_group), ("new", &new_group)] {
        let shard = Shard {
            group: shard_group.clone(),
            index: 0,
            total: 20,
        };
        ingest(&mut store, &shard_msg("body", key, shard), start);
    }

    let mut tickets: Vec<_> = store
        .repair_tickets(start + REASSEMBLY_REPAIR_IDLE)
        .collect();
    tickets.sort_by_key(|ticket| ticket.group.to_string());

    assert_eq!(tickets.len(), 2, "each stalled group has a ticket");
    assert_eq!(
        tickets[0].author,
        author_of("old"),
        "the ticket of the first group names a key other than the one that sent its shards"
    );
    assert_eq!(
        tickets[1].author,
        author_of("new"),
        "the ticket of the second group names a key other than the one that sent its shards"
    );
}

#[test]
fn shard_cache_serves_requested_frames_and_evicts_whole_groups() {
    use habilis_network_util::consts::SHARD_CACHE_BUDGET_BYTES;
    let _guard = ::habilis_network_test_tracing::init();
    let mut cache = super::ShardCache::default();
    let first = group("00000000-0000-4000-8000-0000000000c1");
    let frame =
        |tag: u8, len: usize| messages::WireFrame::fixture_raw(bytes::Bytes::from(vec![tag; len]));
    cache.insert(first.clone(), vec![frame(1, 10), frame(2, 10)]);
    let served: Vec<_> = cache.frames(&first, &[1, 7]).collect();
    assert_eq!(served.len(), 1, "out-of-range idx skipped");
    assert_eq!(
        served[0].as_bytes()[0],
        2,
        "the shard cache serves the requested frame"
    );

    // A budget-filling newcomer evicts the oldest group whole.
    let second = group("00000000-0000-4000-8000-0000000000c2");
    cache.insert(second.clone(), vec![frame(3, SHARD_CACHE_BUDGET_BYTES)]);
    let evicted: Vec<_> = cache.frames(&first, &[0]).collect();
    assert!(evicted.is_empty(), "old group evicted");
    let kept: Vec<_> = cache.frames(&second, &[0]).collect();
    assert_eq!(kept.len(), 1, "the newest group always stays");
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
fn a_small_group_that_lost_a_shard_completes_from_its_repair_ticket() {
    use habilis_network_util::consts::REASSEMBLY_REPAIR_IDLE;
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let mut store = ReassemblyStore::default();
    let small = group("00000000-0000-4000-8000-00000000000c");
    let first = shard_msg(
        "one",
        "a",
        Shard {
            group: small.clone(),
            index: 0,
            total: 2,
        },
    );
    let second = shard_msg(
        "two",
        "a",
        Shard {
            group: small.clone(),
            index: 1,
            total: 2,
        },
    );
    ingest(&mut store, &first, start);

    // The second shard is lost. Once the group stalls, its repair ticket asks for it.
    let stalled = start + REASSEMBLY_REPAIR_IDLE;
    let tickets: Vec<_> = store.repair_tickets(stalled).collect();
    let ticket = tickets
        .iter()
        .find(|ticket| ticket.group == small)
        .expect("a stalled small group is ticketed");
    assert_eq!(
        ticket.missing,
        vec![1],
        "the ticket asks for the lost shard"
    );

    // The author re-serves that shard, and the body completes.
    assert!(
        matches!(
            ingest(&mut store, &second, stalled),
            ShardIngest::Complete(_)
        ),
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
    let chunks: Vec<&str> = split_body(&body, 16)
        .expect("60 bytes at budget 16 fits in MAX shards")
        .collect();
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
    let chunks: Vec<&str> = split_body(&body, 8).expect("fits in MAX shards").collect();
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

/// The shard frames of `body` as the sender builds them: split at `budget`, one frame per chunk.
fn shards_of(body: &str, budget: usize) -> Vec<Verified> {
    let chunks: Vec<&str> = split_body(body, budget)
        .expect("the body fits the shard cap")
        .collect();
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
        for chunk in split_body(&body, budget).expect("the body fits the shard cap") {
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
